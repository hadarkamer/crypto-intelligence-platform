"""Authenticated worksheet collection on the existing job table and model routes."""
import asyncio
import hmac
import os
import re
from datetime import datetime, timedelta, timezone
from uuid import UUID, uuid4

from aiohttp import web

from numeric_inputs.scoped_dispatch import SCOPE_OPEN, evidence_available, not_stopped

PAIRED_SYMBOLS = ('BTC', 'ETH')
SYMBOLS = (*PAIRED_SYMBOLS, 'SOL', 'ZEC', 'HYPE')
MODELS = (1, 2, 3)
TIMEFRAMES = ('12H', '24H', '48H', '1W')


def authorize(request):
    expected = os.getenv('COINGLASS_COLLECTOR_TOKEN', '')
    supplied = request.headers.get('Authorization', '')
    if (len(expected) < 32 or len(supplied) > 1024
            or not hmac.compare_digest(supplied.encode(), ('Bearer ' + expected).encode())):
        raise web.HTTPUnauthorized()


async def capabilities(request, active, store_ready):
    import scoped_worker
    authorize(request)
    ready = active and store_ready and scoped_worker.available()
    if ready:
        account = await scoped_worker.account_status()
        ready = (account.get('code') == 'ready' or
                 account.get('code') == 'map_in_progress' and account.get('active_fixed_cycle') is True)
    result = {'ok': bool(ready), 'fixed_cycle_id_supported': bool(ready)}
    if ready:
        result.update(fixed_followup_supported=True,requested_targets_supported=True,
                      fixed_model_lanes_supported=True,
                      supported_models=MODELS,supported_timeframes=TIMEFRAMES,
                      supported_symbols=SYMBOLS, numeric_reader='coinglass.basic.v1',
                      acceptance='verified_basic', worker_concurrency=2,
                      basic_profiles={'mode':'Coin','reader':'coinglass.basic.v1','symbols':SYMBOLS,
                                      'heatmap_models':MODELS,'timeframes':TIMEFRAMES})
    return web.json_response(result, headers={'Cache-Control':'no-store'})


def initialize(c):
    # Make the legacy uniqueness fence specific to its protocol before dropping
    # the old all-protocol index. PostgreSQL applies these changes atomically.
    c.execute("""ALTER TABLE public.ai_collection_bridge_jobs
        ADD COLUMN IF NOT EXISTS symbol text NOT NULL DEFAULT 'BTC',
        ADD COLUMN IF NOT EXISTS attempt integer NOT NULL DEFAULT 1 CHECK(attempt BETWEEN 1 AND 3),
        ADD COLUMN IF NOT EXISTS logical_request_id uuid,
        ADD COLUMN IF NOT EXISTS fixed_cycle_id uuid,
        ADD COLUMN IF NOT EXISTS followup_of uuid,
        ADD COLUMN IF NOT EXISTS followup_targets text[],
        ADD COLUMN IF NOT EXISTS fixed_worker_guard jsonb,
        ADD COLUMN IF NOT EXISTS fixed_model_lanes boolean NOT NULL DEFAULT false""")
    c.execute("""CREATE UNIQUE INDEX IF NOT EXISTS ai_collection_bridge_legacy_active_model_tf
        ON public.ai_collection_bridge_jobs(heatmap_model,timeframe)
        WHERE fixed_cycle_id IS NULL AND status IN ('queued','running')""")
    c.execute("""CREATE UNIQUE INDEX IF NOT EXISTS ai_collection_bridge_fixed_cycle_map
        ON public.ai_collection_bridge_jobs(fixed_cycle_id,symbol,heatmap_model,timeframe)
        WHERE fixed_cycle_id IS NOT NULL""")
    c.execute("""CREATE INDEX IF NOT EXISTS ai_collection_bridge_followup_target
        ON public.ai_collection_bridge_jobs(followup_of,symbol,heatmap_model,timeframe)
        WHERE followup_of IS NOT NULL""")
    c.execute("DROP INDEX IF EXISTS public.ai_collection_bridge_one_active_model_tf")


def earlier_fixed_head(c):
    import scoped_worker
    if not scoped_worker.available():
        return False
    # A held cycle (or an unavailable evidence table) cannot monopolize the legacy scheduler.
    has_source = """OR EXISTS (SELECT 1 FROM public.ai_collection_bridge_evidence e WHERE e.job_id=q.id
                    AND e.image_png IS NOT NULL AND e.diagnostic ? 'measured_btc_v1')""" if evidence_available(c) else ''
    row = c.execute(f"""SELECT fixed_cycle_id IS NOT NULL AS paired
        FROM public.ai_collection_bridge_jobs q
        WHERE q.status='queued' AND (q.fixed_cycle_id IS NULL OR ({SCOPE_OPEN} AND (
            (q.followup_targets IS NOT NULL OR q.symbol='BTC' AND q.heatmap_model=1 AND q.timeframe='12H') {has_source})))
        ORDER BY created_at,id LIMIT 1""").fetchone()
    return bool(row and row['paired'])


def validated_identity(store, body):
    from collection_bridge import BridgeError
    fields = {'fixed_cycle_id','request_id','symbol','attempt','timeframe'}
    if set(body) not in (fields, fields | {'followup_of','followup_targets'},
                         fields | {'requested_targets'}, fields | {'requested_targets','parallel_models'}):
        raise BridgeError('invalid_request','Invalid fixed-cycle fields')
    try:
        cycle = UUID(body['fixed_cycle_id'])
        rid = UUID(body['request_id'])
        if cycle.version != 4 or str(cycle) != body['fixed_cycle_id']:
            raise ValueError()
    except (ValueError,TypeError,AttributeError):
        raise BridgeError('invalid_request_id','Invalid cycle or request identifier') from None
    symbol, tf = body['symbol'], body['timeframe']
    if (symbol not in SYMBOLS or tf not in TIMEFRAMES or type(body['attempt']) is not int
            or body['attempt'] != 1 or store.heatmap_model not in MODELS):
        raise BridgeError('invalid_fixed_cycle','Unsupported map or attempt')
    parent = None
    targets = body.get('requested_targets')
    if 'followup_of' in body:
        try:
            parent = UUID(body['followup_of'])
            if parent.version != 4 or str(parent) != body['followup_of'] or parent == cycle:
                raise ValueError()
        except (ValueError, TypeError, AttributeError):
            raise BridgeError('invalid_fixed_cycle','Invalid original cycle') from None
        targets = body['followup_targets']
    if 'followup_targets' in body or 'requested_targets' in body:
        universe = [f'{coin}:{model}:{interval}' for coin in SYMBOLS for model in MODELS for interval in TIMEFRAMES]
        if (not isinstance(targets,list) or not 1 <= len(targets) <= len(universe)
                or any(not isinstance(key,str) or key not in universe for key in targets)
                or len(set(targets)) != len(targets) or f'{symbol}:{store.heatmap_model}:{tf}' not in targets):
            raise BridgeError('invalid_fixed_cycle','Invalid target manifest')
        targets = [key for key in universe if key in targets]
        coins = {key.split(':', 1)[0] for key in targets}
        if len(coins) > 1 and coins != set(PAIRED_SYMBOLS):
            raise BridgeError('invalid_fixed_cycle','Unsupported combined worksheet scope')
    elif symbol not in PAIRED_SYMBOLS:
        raise BridgeError('invalid_fixed_cycle','This symbol requires an explicit worksheet scope')
    model_lanes = 'parallel_models' in body
    if model_lanes and (symbol not in PAIRED_SYMBOLS or body['parallel_models'] is not True or
                        set(targets) != {f'{symbol}:{model}:{interval}' for model in MODELS for interval in TIMEFRAMES}):
        raise BridgeError('invalid_fixed_cycle','Parallel models require all twelve maps for one coin')
    return cycle,rid,symbol,tf,parent,targets,model_lanes


def view(row):
    from collection_bridge import envelope
    result = dict(envelope(row), symbol=row['symbol'], attempt=row['attempt'],
                  request_id=str(row['logical_request_id']))
    if row['status']=='failed' and result.get('error'):
        result['error'].update(stage=row.get('error_stage'),reason=row.get('error_reason'))
    return result


def failure_cause(connection, job_ids):
    """Read only identifiers generated by the reader, bound to the failed job's original Coin map."""
    if not job_ids or not evidence_available(connection):
        return {}
    phases = tuple('basic_'+phase+'_'+part for phase in ('closing','opening')
                   for part in ('visual_intervention','axis_motion','price_readout'))
    # Project bounded fields in SQL. The image and the remainder of the source document stay in the database.
    columns = ','.join(f"p->'{phase}'->>'status' AS {phase}_status,"
                       f"p->'{phase}'->>'condition' AS {phase}_reason" for phase in phases)
    rows = connection.execute(f"""SELECT j.id,p#>>'{{failure,name}}' AS stage,p#>>'{{failure,condition}}' AS reason,
            p#>>'{{failure,secondary_guard_code}}' AS navigation_guard,
            {columns}
        FROM public.ai_collection_bridge_jobs j JOIN public.ai_collection_bridge_evidence e ON e.job_id=j.id
        CROSS JOIN LATERAL (SELECT e.diagnostic->'measured_btc_partial_v1' AS p) partial
        WHERE j.id=ANY(%s::uuid[]) AND j.fixed_cycle_id IS NOT NULL AND j.status='failed'
          AND p->>'run_id'=j.id::text AND p->'identity' @>
              jsonb_build_object('mode','Coin','symbol',j.symbol,'heatmap_model',j.heatmap_model,'timeframe',j.timeframe)
        """,(job_ids,)).fetchall()
    causes = {}
    for row in rows:
        stage, reason = row['stage'], row['reason']
        if stage == 'map_navigation' and row['navigation_guard'] == 'source_navigation_changed':
            reason = 'source_navigation_changed'
        if stage in ('basic_verified_price_axis', 'basic_closing_price_axis'):
            prefix = 'basic_closing_' if stage == 'basic_closing_price_axis' else 'basic_opening_'
            for phase in phases:
                if not phase.startswith(prefix):
                    continue
                if (prefix == 'basic_closing_' or phase.endswith('visual_intervention')
                        or reason not in ('StageFailure','TimeoutError','source_not_readable')) and row[phase+'_reason'] != reason:
                    continue
                if row[phase+'_status']=='failed' and row[phase+'_reason']:
                    stage,reason = phase,row[phase+'_reason']
                    if phase.endswith('_axis_motion') and reason=='motion_unverified' and row['reason']=='TimeoutError':
                        reason = 'source_timeout'
                    break
        # Generic exception classes, broad outcome codes and free-form messages do not identify a repeated cause.
        safe = r'[a-z][a-z0-9_]{0,79}'
        if (isinstance(stage,str) and re.fullmatch(safe,stage)
                and isinstance(reason,str) and re.fullmatch(safe,reason)
                and reason not in ('reader_failed','scan_failed','source_not_readable','source_capture_failed','motion_unverified')):
            causes[row['id']] = {'error_stage':stage,'error_reason':reason}
    return causes


def _cycle_history_with_scope(store, cycle):
    with store.connect() as c:
        c.execute('SET TRANSACTION READ ONLY')
        rows = c.execute("""SELECT id,logical_request_id,symbol,heatmap_model,timeframe,status,
                created_at,finished_at,error_code,followup_of,followup_targets FROM public.ai_collection_bridge_jobs
                WHERE fixed_cycle_id=%s ORDER BY created_at,id LIMIT 25""",(cycle,)).fetchall()
        if len(rows)>24:
            raise ValueError('Invalid fixed cycle size')
        reasons = failure_cause(c,[r['id'] for r in rows if r['status']=='failed'])
    jobs = [dict(job_id=str(r['id']),request_id=str(r['logical_request_id']),symbol=r['symbol'],model=r['heatmap_model'],
                 timeframe=r['timeframe'],status=r['status'],created_at=r['created_at'].isoformat(),
                 finished_at=r['finished_at'].isoformat() if r['finished_at'] else None,error_code=r['error_code'],
                 **reasons.get(r['id'],{'error_stage':None,'error_reason':None})) for r in rows]

    # The insert lock guarantees one immutable membership per cycle. Reject contradictory history.
    plans = {(r['followup_of'], tuple(r['followup_targets'] or ())) for r in rows}
    if len(plans) > 1:
        raise ValueError('Inconsistent cycle plan')
    parent, targets = next(iter(plans), (None, ()))
    return jobs, {'followup_of': str(parent) if parent else None,
                  'requested_targets': list(targets) if targets else None}


def cycle_history(store, cycle):
    jobs, _ = _cycle_history_with_scope(store, cycle)
    return jobs


async def history_handler(request, store):
    authorize(request)
    if store is None:
        raise web.HTTPServiceUnavailable()
    try:
        key = request.match_info['cycle_id']
        cycle = UUID(key)
        if cycle.version != 4 or str(cycle) != key:
            raise ValueError()
    except (ValueError,AttributeError):
        raise web.HTTPBadRequest() from None
    jobs, scope = await asyncio.to_thread(_cycle_history_with_scope,store,cycle)
    if not jobs:
        return web.json_response({'error':{'code':'fixed_cycle_not_found'}},status=404,headers={'Cache-Control':'no-store'})
    return web.json_response({'cycle_id':key,'jobs':jobs,**scope},headers={'Cache-Control':'no-store'})


def previous(c, store, cycle, rid, symbol, tf, parent, targets, model_lanes):
    from collection_bridge import BridgeError
    row = c.execute("""SELECT j.id,j.fixed_cycle_id,j.followup_of,j.followup_targets,j.logical_request_id,j.symbol,j.attempt,j.fixed_model_lanes,
            j.heatmap_model,j.timeframe,j.status,j.result,j.error_code
        FROM public.ai_collection_bridge_requests r
        JOIN public.ai_collection_bridge_jobs j ON j.id=r.job_id WHERE r.id=%s""",(rid,)).fetchone()
    if row and (row['fixed_cycle_id'],row['logical_request_id'],row['symbol'],row['heatmap_model'],row['timeframe'],
                row['followup_of'],row['followup_targets']) != (cycle,rid,symbol,store.heatmap_model,tf,parent,targets):
        raise BridgeError('idempotency_conflict','Request id belongs to another map or protocol',409)
    if row and parent is None and row['fixed_model_lanes'] != model_lanes:
        raise BridgeError('idempotency_conflict','Cycle already has a different lane layout',409)
    if row and row['status']=='failed':
        row.update(failure_cause(c,[row['id']]).get(row['id'],{}))
    return view(row) if row else None


def existing(store, identity):
    with store.connect() as c:
        return previous(c,store,*identity)


def insert(store, identity):
    from collection_bridge import BridgeError, CREATE_LOCK
    cycle,rid,symbol,tf,parent,targets,model_lanes = identity
    with store.connect() as c:
        c.execute('SELECT pg_advisory_xact_lock(%s)',(CREATE_LOCK,))
        saved = previous(c,store,*identity)
        if saved: return saved
        scope = c.execute("""SELECT EXISTS (SELECT FROM public.ai_collection_bridge_jobs
                WHERE fixed_cycle_id=%s AND symbol=%s AND heatmap_model=%s AND timeframe=%s) AS duplicate,
                EXISTS (SELECT FROM public.ai_collection_bridge_jobs WHERE fixed_cycle_id=%s AND
                    (followup_of IS DISTINCT FROM %s::uuid OR followup_targets IS DISTINCT FROM %s::text[]
                      OR (%s::uuid IS NULL AND fixed_model_lanes IS DISTINCT FROM %s))) AS other_plan,
                EXISTS (SELECT FROM public.ai_collection_bridge_jobs WHERE followup_of=%s) AS superseded""",
                (cycle,symbol,store.heatmap_model,tf,cycle,parent,targets,parent,model_lanes,cycle)).fetchone()
        if scope['duplicate']:
            raise BridgeError('idempotency_conflict','Map already belongs to a request in this cycle',409)
        if scope['other_plan']:
            raise BridgeError('idempotency_conflict','Cycle already has a different scope',409)
        # An original POST can arrive after a follow-up was started for a previously absent row.
        if scope['superseded']:
            raise BridgeError('cycle_closed','A follow-up already owns the remaining targets',409)
        # The requested cycle is isolated from automatic cache/reuse. Another
        # active fixed cycle cannot reserve this same target a second time.
        if c.execute(f"""SELECT 1 FROM public.ai_collection_bridge_jobs q WHERE fixed_cycle_id IS NOT NULL
                AND {not_stopped('q')} AND symbol=%s AND heatmap_model=%s AND timeframe=%s
                AND status IN ('queued','running')""",
                (symbol,store.heatmap_model,tf)).fetchone():
            raise BridgeError('map_in_progress','This map already has an active cycle',409)
        if parent:
            root = c.execute("""SELECT followup_of,followup_targets,fixed_model_lanes FROM public.ai_collection_bridge_jobs
                    WHERE fixed_cycle_id=%s ORDER BY created_at,id LIMIT 1""",(parent,)).fetchone()
            if root and (root['followup_of'] is not None or
                         (root['followup_targets'] is not None and not set(targets).issubset(root['followup_targets']))):
                raise BridgeError('invalid_fixed_cycle','Follow-up targets must belong to the original cycle',409)
            model_lanes = bool(root and root['fixed_model_lanes'])
            original = c.execute("""SELECT id,status FROM public.ai_collection_bridge_jobs
                WHERE (fixed_cycle_id=%s OR followup_of=%s) AND symbol=%s AND heatmap_model=%s AND timeframe=%s
                AND status IN ('ready','queued','running')
                ORDER BY (status='ready') DESC,created_at DESC,id LIMIT 1""",
                (parent,parent,symbol,store.heatmap_model,tf)).fetchone()
            if original and original['status']=='ready':
                error = BridgeError('result_already_available','Recover the previously completed job',409)
                error.recovery_job_id = str(original['id'])
                raise error
            if original and original['status'] in ('queued','running'):
                raise BridgeError('map_in_progress','Original job has not finished',409)
        if targets is None and (symbol,store.heatmap_model,tf) == ('BTC',1,'12H'):
            # Use the legacy retention windows, only for old terminal fixed jobs.
            # A nonterminal job may still need its evidence for local recovery.
            c.execute("""UPDATE public.ai_collection_bridge_evidence e SET image_png=NULL
                FROM public.ai_collection_bridge_jobs j WHERE e.job_id=j.id AND j.fixed_cycle_id IS NOT NULL
                AND j.status IN ('ready','failed') AND j.finished_at < now()-interval '6 hours'
                AND e.image_png IS NOT NULL""")
            c.execute("""UPDATE public.ai_collection_bridge_jobs SET image_png=NULL
                WHERE fixed_cycle_id IS NOT NULL AND status IN ('ready','failed')
                AND finished_at<now()-interval '6 hours' AND image_png IS NOT NULL""")
            c.execute("""DELETE FROM public.ai_collection_bridge_jobs expired WHERE fixed_cycle_id IS NOT NULL
                AND status IN ('ready','failed') AND finished_at<now()-interval '7 days'
                AND (fixed_worker_guard IS NULL OR NOT EXISTS (SELECT 1 FROM public.ai_collection_bridge_jobs live
                    WHERE live.fixed_cycle_id=expired.fixed_cycle_id AND live.status IN ('queued','running')))""")
        row = c.execute("""INSERT INTO public.ai_collection_bridge_jobs
            (id,logical_request_id,fixed_cycle_id,symbol,heatmap_model,timeframe,followup_of,followup_targets,attempt,status,fixed_model_lanes)
            VALUES(%s,%s,%s,%s,%s,%s,%s,%s,1,'queued',%s)
            RETURNING id,logical_request_id,symbol,heatmap_model,timeframe,attempt,status,result,error_code""",
            (uuid4(),rid,cycle,symbol,store.heatmap_model,tf,parent,targets,model_lanes)).fetchone()
        c.execute("""INSERT INTO public.ai_collection_bridge_requests(id,timeframe,job_id,heatmap_model)
                     VALUES(%s,%s,%s,%s)""",(rid,tf,row['id'],store.heatmap_model))
        return view(row)


async def start(store, body):
    from collection_bridge import BridgeError
    import scoped_worker
    identity = validated_identity(store,body)
    saved = await asyncio.to_thread(existing,store,identity)
    if saved: return saved
    if not scoped_worker.available():
        raise BridgeError('collector_unavailable','Fixed-cycle runtime unavailable',503)
    status = await scoped_worker.account_status(str(identity[0]))
    code = status.get('code')
    if code != 'ready':
        # A concurrent submission may have committed while the account was checked.
        saved = await asyncio.to_thread(existing,store,identity)
        if saved: return saved
        statuses = {'source_rate_limited':429,'source_login_required':409,'map_in_progress':409}
        error = BridgeError(code if code in statuses else 'collector_unavailable',
                            'Fixed-cycle account is not ready',statuses.get(code,503))
        seconds = status.get('retry_after_seconds')
        if code=='source_rate_limited' and type(seconds) is int and seconds>0:
            error.fixed_cycle_rate_limit = True
            error.retry_after_seconds = seconds
            error.retry_at = (datetime.now(timezone.utc)+timedelta(seconds=seconds)).isoformat()
        raise error
    result = await asyncio.to_thread(insert,store,identity)
    scoped_worker.wake()
    return result


def exact(store, jid, symbol, evidence=False):
    if symbol not in SYMBOLS: return None
    with store.connect() as c:
        if evidence:
            row = c.execute("""SELECT COALESCE(j.image_png,e.image_png) AS image_png
                FROM public.ai_collection_bridge_jobs j LEFT JOIN public.ai_collection_bridge_evidence e ON e.job_id=j.id
                WHERE j.id=%s AND j.heatmap_model=%s AND j.symbol=%s AND j.fixed_cycle_id IS NOT NULL
                AND j.status IN ('ready','failed') AND j.created_at>now()-interval '6 hours'""",
                (jid,store.heatmap_model,symbol)).fetchone()
            return bytes(row['image_png']) if row and row['image_png'] else None
        row = c.execute("""SELECT id,logical_request_id,symbol,heatmap_model,timeframe,attempt,status,result,error_code
                  FROM public.ai_collection_bridge_jobs
                  WHERE id=%s AND heatmap_model=%s AND symbol=%s AND fixed_cycle_id IS NOT NULL""",
                  (jid,store.heatmap_model,symbol)).fetchone()
        if row and row['status']=='failed':
            row.update(failure_cause(c,[row['id']]).get(row['id'],{}))
        return view(row) if row else None
