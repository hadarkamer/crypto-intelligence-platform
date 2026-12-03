"""Drain the existing CoinGlass ledger under one account owner and a bounded set of tabs."""
import asyncio
from contextlib import asynccontextmanager, nullcontext, suppress
from contextvars import ContextVar
import json
import os
from pathlib import Path
import signal
import socket
import sys
import tempfile
from time import monotonic, time

from model1_execution import CODES, StageFailure
from modern_map_checkpoint import CheckpointStore
from session_runtime import ManagedSession
from scoped_dispatch import SCOPE_OPEN, not_stopped
from symbol_jobs import finish_claim, valid_result

MAX_JOBS = 96
JOB_DEADLINE = 350
FIXED_IDLE_SECONDS = 60
FIXED_RUN_SECONDS = 3600
_MAP_METRICS = ContextVar("coinglass_cycle_map_metrics", default=None)


def tab_limit():
    value = os.environ.get('COINGLASS_CYCLE_TABS', '1')
    if value not in tuple(str(i) for i in range(1,9)):
        raise ValueError('invalid_coinglass_cycle_tabs')
    return int(value)


def fixed_tab_symbols(width):
    """Optional mapping in lane order for a single full model/range cycle."""
    from symbol_jobs import active_basic_symbols
    raw = os.environ.get('COINGLASS_CYCLE_FIXED_SYMBOLS')
    if raw is None:
        return ()
    symbols = tuple(item.strip() for item in raw.split(','))
    if (symbols != ('BTC', 'ETH') or width != len(symbols)
            or not set(symbols).issubset(active_basic_symbols())):
        raise ValueError('invalid_coinglass_cycle_fixed_symbols')
    return symbols


def require_owner(conn):
    from collection_bridge import WORK_LOCK
    row = conn.execute("""SELECT EXISTS (SELECT 1 FROM pg_locks WHERE locktype='advisory'
        AND granted AND mode='ExclusiveLock' AND pid=pg_backend_pid() AND classid=0 AND objid=%s AND objsubid=1
        AND database=(SELECT oid FROM pg_database WHERE datname=current_database())) AS held""",
        (WORK_LOCK,)).fetchone()
    if not row or not row['held']:
        raise RuntimeError('cycle_ownership_lost')


def next_claim(conn, guard, *, symbols=None, model=None, timeframe=None, cycle_id=None, include_heads=False):
    """The first and every subsequent tab share the same scope and owner fence."""
    from symbol_jobs import BASIC_RANGES, active_basic_symbols
    with guard, conn.transaction():
        require_owner(conn)
        if cycle_id is None and not include_heads:
            raise RuntimeError('fixed_cycle_required')
        return conn.execute(f"""UPDATE public.ai_collection_bridge_jobs SET status='running',started_at=clock_timestamp()
            WHERE id=(SELECT q.id FROM public.ai_collection_bridge_jobs q WHERE q.status='queued'
            AND q.fixed_cycle_id IS NOT NULL
            AND q.symbol=ANY(%s) AND q.heatmap_model BETWEEN %s AND %s AND q.timeframe=ANY(%s)
            AND (%s::uuid IS NULL OR q.fixed_cycle_id=%s::uuid)
            AND (NOT %s OR {SCOPE_OPEN} AND (q.followup_targets IS NOT NULL OR q.symbol='BTC' AND q.heatmap_model=1 AND q.timeframe='12H' OR EXISTS (
                    SELECT 1 FROM public.ai_collection_bridge_evidence e WHERE e.job_id=q.id
                    AND e.image_png IS NOT NULL AND e.diagnostic ? 'measured_btc_v1')))
            AND (NOT %s OR NOT EXISTS (SELECT 1 FROM public.ai_collection_bridge_jobs legacy
                WHERE legacy.fixed_cycle_id IS NULL AND legacy.status='queued'
                AND (legacy.created_at,legacy.id)<(q.created_at,q.id)))
            AND NOT EXISTS (SELECT 1 FROM public.ai_collection_bridge_jobs r WHERE r.status='running'
                AND (r.fixed_cycle_id IS NULL OR {not_stopped('r')})
                AND (r.symbol,r.heatmap_model,r.timeframe)=(q.symbol,q.heatmap_model,q.timeframe))
            ORDER BY CASE WHEN q.followup_targets IS NOT NULL AND q.fixed_cycle_id=%s::uuid THEN
                       array_position(q.followup_targets,concat_ws(':',q.symbol,q.heatmap_model,q.timeframe)) END,
                     q.created_at,q.id FOR UPDATE OF q SKIP LOCKED LIMIT 1) RETURNING *""",
            (active_basic_symbols() if symbols is None else list(symbols),
             model or 1, model or 3, [timeframe] if timeframe else list(BASIC_RANGES),
             cycle_id,cycle_id,include_heads,include_heads,cycle_id)).fetchone()


class DispatchBusy(Exception):
    pass


def first_claim(store, fixed_symbols=(), *, cycle_id=None, token=None, report_busy=False, report=None):
    """Use the existing advisory owner and stale-job policy for the numerical maps."""
    from collection_bridge import WORK_LOCK
    from symbol_jobs import BASIC_RANGES, active_basic_symbols
    conn = store.connect()
    try:
        with conn.transaction():
            held = conn.execute("SELECT pg_try_advisory_lock(%s) AS held",(WORK_LOCK,)).fetchone()['held']
        if report:
            report('owner_acquired' if held else 'ownership_checked')
        if not held:
            if report_busy:
                raise DispatchBusy()
            conn.close()
            return None
        with conn.transaction():
            require_owner(conn)
            if token is not None and not conn.execute("""SELECT 1 FROM public.ai_collection_bridge_jobs
                    WHERE fixed_cycle_id=%s AND fixed_worker_guard->>'state'='running'
                    AND fixed_worker_guard->>'token'=%s""",(cycle_id,token)).fetchone():
                raise DispatchBusy()
            # An exclusive WORK_LOCK means the preceding session owner has gone.
            # Reopen a committed source without spending a network retry. The
            # old start timestamp stops being publishable in this transaction.
            scope = active_basic_symbols(),list(BASIC_RANGES),cycle_id,cycle_id
            conn.execute(f"""UPDATE public.ai_collection_bridge_jobs q SET status='queued',started_at=NULL
                WHERE q.fixed_cycle_id IS NOT NULL AND q.status='running' AND q.symbol=ANY(%s) AND q.heatmap_model BETWEEN 1 AND 3
                AND q.timeframe=ANY(%s) AND (%s::uuid IS NULL OR q.fixed_cycle_id=%s::uuid) AND {SCOPE_OPEN} AND EXISTS (
                    SELECT 1 FROM public.ai_collection_bridge_evidence e WHERE e.job_id=q.id
                    AND e.image_png IS NOT NULL AND e.diagnostic ? 'measured_btc_v1')""", scope)
            # An absent owner cannot resume a fixed browser run. Preserve complete source receipts
            # recovered above. Close abandoned work so it never falls through to an ordinary lane.
            conn.execute(f"""UPDATE public.ai_collection_bridge_jobs q SET status='failed',
                error_code='interrupted',finished_at=clock_timestamp()
                WHERE fixed_cycle_id IS NOT NULL AND status IN ('running','queued')
                AND (%s::uuid IS NULL OR q.fixed_cycle_id=%s::uuid) AND {SCOPE_OPEN}
                AND NOT EXISTS (SELECT 1 FROM public.ai_collection_bridge_evidence e WHERE e.job_id=q.id
                    AND e.image_png IS NOT NULL AND e.diagnostic ? 'measured_btc_v1')
                AND (q.status='running' OR q.followup_targets IS NULL AND (EXISTS (SELECT 1 FROM public.ai_collection_bridge_jobs h
                    WHERE h.fixed_cycle_id=q.fixed_cycle_id AND h.symbol='BTC' AND h.heatmap_model=1
                    AND h.timeframe='12H' AND (h.status IN ('ready','failed') OR h.started_at IS NOT NULL))
                    OR q.created_at < clock_timestamp()-%s*interval '1 second' AND NOT EXISTS (
                    SELECT 1 FROM public.ai_collection_bridge_jobs h WHERE h.fixed_cycle_id=q.fixed_cycle_id
                    AND h.symbol='BTC' AND h.heatmap_model=1 AND h.timeframe='12H')))""", (cycle_id,cycle_id,JOB_DEADLINE))
        if report:
            report('orphan_review_complete')
        row = next_claim(conn,nullcontext(),cycle_id=cycle_id,include_heads=True)
        if report and row:
            report('job_claimed',row['id'])
        if row:
            if row.get('fixed_cycle_id'):
                with conn.transaction():
                    # Identify this already-fenced owner for the authenticated capability read during a run.
                    conn.execute("SELECT set_config('application_name',%s,false)",('coinglass-fixed-'+str(row['id']),))
                    guard=conn.execute("""SELECT fixed_worker_guard AS value FROM public.ai_collection_bridge_jobs
                        WHERE fixed_cycle_id=%s ORDER BY created_at,id LIMIT 1""",(row['fixed_cycle_id'],)).fetchone()
                    row['paused_seconds']=float((guard['value'] or {}).get('paused_seconds',0)) if guard else 0
                    row['receipt_recovery'] = bool(conn.execute("""SELECT 1 FROM public.ai_collection_bridge_evidence
                        WHERE job_id=%s AND image_png IS NOT NULL AND diagnostic ? 'measured_btc_v1'""",
                        (row['id'],)).fetchone())
                    if row.get('followup_targets'):
                        # A resumed drain must continue waiting for never-submitted targets, but
                        # completed ledger rows and already recoverable parent results need no tab.
                        terminal = conn.execute("""SELECT symbol,heatmap_model,timeframe
                            FROM public.ai_collection_bridge_jobs WHERE fixed_cycle_id=%s
                            AND status IN ('ready','failed')
                            UNION
                            SELECT p.symbol,p.heatmap_model,p.timeframe FROM public.ai_collection_bridge_jobs p
                            WHERE p.status='ready' AND (p.fixed_cycle_id=%s OR p.followup_of=%s)
                            AND NOT EXISTS (SELECT FROM public.ai_collection_bridge_jobs pending
                                WHERE pending.fixed_cycle_id=%s AND pending.status IN ('queued','running')
                                AND (pending.symbol,pending.heatmap_model,pending.timeframe)=
                                    (p.symbol,p.heatmap_model,p.timeframe))""",
                            (row['fixed_cycle_id'],row['followup_of'],row['followup_of'],row['fixed_cycle_id'])).fetchall()
                        completed = {f"{item['symbol']}:{item['heatmap_model']}:{item['timeframe']}" for item in terminal}
                        row['followup_targets'] = [key for key in row['followup_targets'] if key not in completed]
            return conn,row
    except BaseException:
        conn.close()
        raise
    conn.close()
    return None


@asynccontextmanager
async def browser_child(owner, root, width):
    from session_runtime import WORKER_ENV
    env = {name: os.environ[name] for name in WORKER_ENV if name in os.environ
           and name not in ('OPENAI_API_KEY','OPENAI_MARKET_SCANNER_MODEL','PYTHONPATH','PYTHONHOME')}
    here = Path(__file__).resolve().parent
    transport = proc = None
    parents, children, streams = [], [], []
    try:
        await owner.begin()
        owner.message_budget = 32 + MAX_JOBS * 2
        transport = await owner.open_transport(env)
        for _ in range(width):
            local, remote = socket.socketpair()
            parents.append(local)
            children.append(remote)
        proc = await asyncio.create_subprocess_exec(sys.executable, '-B', str(here/'modern_map_cycle_child.py'),
            str(root), *(str(s.fileno()) for s in children), cwd=here, env=transport.env,
            pass_fds=(*transport.pass_fds,*(s.fileno() for s in children)),start_new_session=True,
            stderr=asyncio.subprocess.DEVNULL)
        transport.spawned()
        for s in children:
            s.close()
        for s in parents:
            streams.append(await asyncio.open_connection(sock=s,limit=4096))
        yield streams
    finally:
        try:
            for _,writer in streams:
                if not writer.is_closing():
                    with suppress(ConnectionError, OSError):
                        writer.write(b'null\n')
            if proc is not None and proc.returncode is None:
                try:
                    await asyncio.wait_for(proc.wait(),8)
                except asyncio.TimeoutError:
                    await stop_child(proc)
        finally:
            for _,writer in streams:
                writer.close()
            for sock in (*children, *parents):
                sock.close()
            await owner.finish(transport)


async def stop_child(proc):
    """Only signal verified children of this reader, including independent OCR groups."""
    pending = [proc.pid]
    handles = []
    # Hold pidfds to avoid ever signalling a recycled PID during cleanup.
    seen = set()
    while pending:
        pid = pending.pop()
        if pid in seen:
            continue
        seen.add(pid)
        try:
            handles.append(os.pidfd_open(pid))
            for path in Path(f'/proc/{pid}/task').glob('*/children'):
                pending.extend(int(v) for v in path.read_text().split())
        except (FileNotFoundError,ProcessLookupError):
            pass
    try:
        for fd in handles:
            with suppress(ProcessLookupError):
                signal.pidfd_send_signal(fd,signal.SIGKILL)
        await asyncio.wait_for(proc.wait(),4)
    finally:
        for fd in handles:
            os.close(fd)


def attach_blocked_job(owner, row, code):
    """Let existing remediation wake every job actually gated on the same incident."""
    from dedicated_auth_state import INCIDENTS, JOBS, OPEN
    from symbol_jobs import canonical_auth_failure
    jid = str(row['id'])
    if code.startswith('auth_') or code=='source_login_required':
        with owner.connection_guard, owner.store.connection.transaction():
            owner.store.connection.execute(f"""INSERT INTO {JOBS}(job_id,incident_id)
                SELECT %s,id FROM {INCIDENTS} WHERE slot=%s AND {OPEN}
                ON CONFLICT(job_id) DO UPDATE SET incident_id=EXCLUDED.incident_id""",(jid,owner.store.slot))
            return canonical_auth_failure(owner.store.connection,owner.store,jid,code)
    return code


def account_block(code):
    return code.startswith('auth_') or code in ('source_login_required', 'source_rate_limited')


def close_blocked_queue(conn, guard, cycle_id, code):
    """Terminate already queued jobs together, preserving any committed source for recovery."""
    from dedicated_auth_state import INCIDENTS, JOBS, OPEN
    from session_state import SLOT
    if not account_block(code):
        return
    with guard, conn.transaction():
        require_owner(conn)
        affected = conn.execute("""UPDATE public.ai_collection_bridge_jobs j SET status='failed',
                finished_at=clock_timestamp(),error_code=%s WHERE j.fixed_cycle_id=%s AND j.status='queued'
                AND NOT EXISTS (SELECT 1 FROM public.ai_collection_bridge_evidence e WHERE e.job_id=j.id
                AND e.image_png IS NOT NULL AND e.diagnostic ? 'measured_btc_v1') RETURNING j.id""",
                (code,cycle_id)).fetchall()
        if affected and code != 'source_rate_limited':
            conn.execute(f"""INSERT INTO {JOBS}(job_id,incident_id)
                SELECT affected.id,i.id FROM unnest(%s::uuid[]) AS affected(id) CROSS JOIN {INCIDENTS} i
                WHERE i.slot=%s AND {OPEN}
                ON CONFLICT(job_id) DO UPDATE SET incident_id=EXCLUDED.incident_id""",
                ([r['id'] for r in affected],SLOT))


class QueueDrain:
    def __init__(self, store, held, row, root, width, fixed_symbols=(), report=None):
        self.report=report
        self.store, self.held, self.root = store, held, root
        self.first, self.width, self.count = row, width, 0
        self.cycle_id = row.get('fixed_cycle_id')
        self.followup_targets = row.get('followup_targets')
        self.receipt_recovery = bool(row.get('receipt_recovery'))
        self.fixed_symbols = fixed_symbols if self.cycle_id and not self.receipt_recovery else ()
        self.model_lanes = bool(row.get('fixed_model_lanes') and self.fixed_symbols)
        self.run_timeout = None
        if self.fixed_symbols:
            # Leave thirty seconds for owned page, process and database cleanup.
            opened = row.get('created_at')
            elapsed = max(0,time()-opened.timestamp()-row.get('paused_seconds',0)) if opened else 0
            self.run_timeout = max(0,FIXED_RUN_SECONDS-30-elapsed)
        self.owner = ManagedSession.from_environment(held,str(row['id']))
        self.trace_source = bool(self.fixed_symbols)
        self.database = asyncio.Lock()
        self.starting = asyncio.Lock()
        self.child = self.streams = None
        self.closed = False

    async def sql(self, function, *args, **kwargs):
        # No tab gets a resident DB connection. Cancellation waits for the one
        # submitted statement before teardown, never starts a competing write.
        async with self.database:
            operation = args[0] if function == self.fenced else function
            key = {'read':'receipt_read', 'commit':'receipt_commit', 'finish_claim':'job_finish'}.get(getattr(operation,'__name__',''))
            started = monotonic()
            task = asyncio.create_task(asyncio.to_thread(function,*args,**kwargs))
            try:
                return await asyncio.shield(task)
            except asyncio.CancelledError:
                with suppress(Exception):
                    await task
                raise
            finally:
                metrics = _MAP_METRICS.get()
                if key and metrics is not None:
                    metrics[key+'_calls'] = metrics.get(key+'_calls',0) + 1
                    metrics[key+'_ms'] = metrics.get(key+'_ms',0) + round((monotonic()-started)*1000)

    def fenced(self, action, *args):
        with self.owner.connection_guard, self.held.transaction():
            require_owner(self.held)
        return action(*args)

    async def claim(self, symbol=None, model=None, timeframe=None):
        async with self.database:
            if self.closed or self.count >= MAX_JOBS or (self.receipt_recovery and self.first is None):
                return None
            if self.first is not None and (symbol is None or self.first['symbol'] == symbol) and (
                    model is None or self.first['heatmap_model'] == model) and (
                    timeframe is None or self.first['timeframe'] == timeframe):
                row,self.first = self.first,None
            elif symbol is not None:
                row = await asyncio.to_thread(next_claim, self.held, self.owner.connection_guard,
                    symbols=(symbol,), model=model, timeframe=timeframe, cycle_id=self.cycle_id)
            else:
                row = await asyncio.to_thread(next_claim, self.held, self.owner.connection_guard)
            if row:
                if self.report:
                    self.report('job_claimed',row['id'])
                self.count += 1
            return row

    async def rows_for_slot(self, index):
        if not self.fixed_symbols:
            while row := await self.claim():
                yield row
            return
        # The app may submit ranges from different model boxes out of order.
        # Keep the same tab open while its next expected ledger entry arrives.
        from symbol_jobs import BASIC_RANGES
        symbol = self.fixed_symbols[index]
        if self.model_lanes:
            model = index + 1
            remaining = {key for key in self.followup_targets or ()
                         if key.startswith(f'{symbol}:{model}:')}
            deadline = monotonic() + FIXED_IDLE_SECONDS
            while remaining and not self.closed:
                row = await self.claim(symbol, model)
                if row:
                    remaining.discard(f"{symbol}:{model}:{row['timeframe']}")
                    yield row
                    deadline = monotonic() + FIXED_IDLE_SECONDS
                elif monotonic() >= deadline:
                    break
                else:
                    await asyncio.sleep(1)
            return
        if self.followup_targets:
            remaining = {key for key in self.followup_targets if key.startswith(symbol + ':')}
            # A prior target can be recovered by the worksheet before its POST.
            # Take any admitted target in manifest order, never wait for that gap.
            deadline = monotonic() + FIXED_IDLE_SECONDS
            while remaining and not self.closed:
                row = await self.claim(symbol)
                if row:
                    remaining.discard(f"{symbol}:{row['heatmap_model']}:{row['timeframe']}")
                    yield row
                    deadline = monotonic() + FIXED_IDLE_SECONDS
                elif monotonic() >= deadline:
                    break
                else:
                    await asyncio.sleep(2)
            return
        for model in (1, 2, 3):
            for timeframe in BASIC_RANGES:
                deadline = monotonic() + FIXED_IDLE_SECONDS
                while not (row := await self.claim(symbol, model, timeframe)):
                    if self.closed or monotonic() >= deadline:
                        return
                    await asyncio.sleep(2)
                yield row

    async def channel(self, index):
        async with self.starting:
            if self.closed:
                raise StageFailure('source_capture_failed')
            if self.streams is None:
                self.child = browser_child(self.owner,self.root,self.width)
                try:
                    self.streams = await self.child.__aenter__()
                except BaseException:
                    self.closed = True
                    self.child = None
                    raise
            return self.streams[index]

    async def result(self, record, root, job, dims):
        source = await self.sql(record.read)
        if source is None:
            return None
        from modern_map_task import numeric_result
        from modern_map_checkpoint import _identity
        import hashlib
        entry, image = source
        try:
            _identity(entry['source'],job,hashlib.sha256(image).hexdigest(),dims)
            result = numeric_result(entry['source']['snapshot'],job,image,restored=True)
        except (KeyError, ValueError, TypeError):
            raise StageFailure('image_evidence_invalid') from None
        if not valid_result(result,image,job,dims[2],dims[1],dims[0],True):
            raise StageFailure('image_evidence_invalid')
        return result,image

    async def process(self, index, row):
        job = str(row['id'])
        dims = row['symbol'],row['heatmap_model'],row['timeframe']
        root = self.root/job
        root.mkdir(mode=0o700)
        record = CheckpointStore(self.store,job,*dims,started_at=row['started_at'])
        # Restore a committed source even when no browser or account is available.
        retained = await self.result(record,root,job,dims)
        if retained:
            if self.report:
                self.report('source_receipt_verified',job)
            return retained
        if self.receipt_recovery:
            raise StageFailure('evidence_store_failed')
        reader, writer = await self.channel(index)
        message = [job,*dims]
        if self.trace_source:
            message.append('trace_source')
        writer.write(json.dumps(message).encode()+b'\n')
        await writer.drain()
        while True:
            line = await reader.readline()
            if not line:
                raise EOFError('cycle_channel_closed')
            op,value = json.loads(line)
            if op=='vision':
                from modern_map_vision import answer_lane
                await answer_lane(reader,writer,row,value)
                continue
            if op=='retire':
                error = EOFError('cycle_tab_retired')
                error.code = value if value in CODES else 'source_capture_failed'
                raise error
            if op=='done':
                if value is not None:
                    raise StageFailure(value)
                break
            if op!='save' or value not in ('S','P'):
                raise StageFailure('evidence_store_failed')
            try:
                await self.sql(self.fenced,record.commit,value.encode(),root)
            except Exception:
                # Commit acknowledgement can be lost. Retry the identical
                # receipt only. No new source read can be requested here.
                try:
                    await self.sql(self.fenced,record.commit,value.encode(),root)
                except Exception:
                    writer.write(b'"failed"\n')
                    await writer.drain()
                    continue
            if self.report:
                self.report('source_receipt_committed' if value=='S' else 'partial_receipt_committed',job)
            writer.write(b'"committed"\n')
            await writer.drain()
        result = json.loads((root/'result.json').read_text())
        image = (root/'image.png').read_bytes()
        if not valid_result(result,image,job,dims[2],dims[1],dims[0],True):
            raise StageFailure('image_evidence_invalid')
        return result,image

    async def finish(self,row,result,image,error=None):
        from collection_metrics import logged_phase
        with logged_phase(str(row['id']), 'collector_db_save_ms'):
            try:
                applied = await self.sql(self.fenced,finish_claim,self.store,row,result,image,error)
            except Exception:
                # A new claim has a different start time, including after a restart.
                applied = await self.sql(self.fenced,finish_claim,self.store,row,result,image,error)

        if applied and self.report:
            self.report('terminal_saved',row['id'])
        return applied

    async def slot(self,index):
        from collection_metrics import queue_wait
        async for row in self.rows_for_slot(index):
            queue_wait(row['id'],row)
            metrics = {'job_id':str(row['id']), 'tab_index':index, 'symbol':row['symbol'],
                       'outcome':'publication_unconfirmed'}
            token = _MAP_METRICS.set(metrics)
            started = monotonic()
            lane_broken = False
            try:
                async with asyncio.timeout(JOB_DEADLINE):
                    result,image = await self.process(index,row)
            except asyncio.CancelledError:
                applied = await self.finish(row,None,None,'interrupted')
                metrics['outcome'] = 'interrupted' if applied else 'superseded' 
                raise
            except Exception as exc:
                lane_broken = isinstance(exc,(TimeoutError,EOFError,ConnectionError))
                code = 'source_timeout' if isinstance(exc,TimeoutError) else 'source_capture_failed'
                error = getattr(exc,'code',code if lane_broken else 'scan_failed')
                if error.startswith('auth_') or error == 'source_login_required':
                    error = await self.sql(attach_blocked_job,self.owner,row,error)
                retained = None
                if lane_broken or error in ('source_capture_failed','evidence_store_failed','worker_crashed'):
                    job = str(row['id'])
                    dims = row['symbol'],row['heatmap_model'],row['timeframe']
                    record = CheckpointStore(self.store,job,*dims,started_at=row['started_at'])
                    retained = await self.result(record,self.root/job,job,dims)
                if retained:
                    applied = await self.finish(row,*retained)
                    metrics['outcome'] = 'ready' if applied else 'superseded'
                else:
                    outcome = error if error in CODES else 'scan_failed'
                    applied = await self.finish(row,None,None,outcome)
                    metrics['outcome'] = outcome if applied else 'superseded'
            else:
                applied = await self.finish(row,result,image)
                metrics['outcome'] = 'ready' if applied else 'superseded'
            finally:
                metrics['elapsed_ms'] = round((monotonic()-started)*1000)
                _MAP_METRICS.reset(token)
                print('COINGLASS_CYCLE_MAP '+json.dumps(metrics,separators=(',',':')),flush=True)
            if self.fixed_symbols and (account_block(metrics['outcome']) or metrics['outcome'] in (
                    'evidence_store_failed','state_store_failed','session_conflict','session_snapshot_failed',
                    'session_transport_failed')):
                self.closed = True
                await self.sql(close_blocked_queue,self.held,self.owner.connection_guard,self.cycle_id,metrics['outcome'])
            if lane_broken:
                # Retire this pipe: unread replies from the failed job cannot
                # be attributed to another job. The other tabs keep draining.
                if self.streams:
                    self.streams[index][1].close()
                return

    async def isolated_slot(self,index):
        try:
            await self.slot(index)
        except Exception:
            # If a row write or its acknowledgement is still unavailable, leave
            # its existing lease and receipt for recovery. Other slots may be
            # able to publish their independent rows.
            print('COINGLASS_CYCLE slot stopped; pending row retains its claim',flush=True)
            if self.fixed_symbols:
                self.closed = True

    async def run(self):
        try:
            async with asyncio.timeout(self.run_timeout), asyncio.TaskGroup() as group:
                for index in range(self.width):
                    group.create_task(self.isolated_slot(index))
        finally:
            if self.child:
                await self.child.__aexit__(None,None,None)


async def run_scoped_cycle(store, cycle_id=None, token=None, report=None):
    """One owned worksheet run or one retained receipt; this process has no unscoped queue mode."""
    width = tab_limit()
    fixed_symbols = fixed_tab_symbols(width)
    if fixed_symbols != ('BTC','ETH'):
        raise RuntimeError('fixed_tabs_missing')
    try:
        claimed = await asyncio.to_thread(first_claim,store,fixed_symbols,cycle_id=cycle_id,token=token,report_busy=True,report=report)
    except DispatchBusy:
        return 'owner_busy'
    if not claimed:
        return 'no_work'
    held,row = claimed
    try:
        if not row.get('receipt_recovery'):
            from scoped_entry import canonical_status
            state = await asyncio.to_thread(canonical_status,held,str(row['fixed_cycle_id']))
            if state['code'] != 'ready':
                code = state['code'] if state['code'] in ('source_login_required','source_rate_limited') else 'interrupted'
                await asyncio.to_thread(finish_claim,store,row,None,None,code)
                await asyncio.to_thread(close_blocked_queue,held,nullcontext(),row['fixed_cycle_id'],code)
                return code
        if not row.get('receipt_recovery'):
            if row.get('fixed_model_lanes'):
                width, fixed_symbols = 3, (row['symbol'],) * 3
            elif row['symbol'] not in fixed_symbols and row.get('followup_targets') and all(
                    key.split(':', 1)[0] == row['symbol'] for key in row['followup_targets']):
                width, fixed_symbols = 1, (row['symbol'],)
        with tempfile.TemporaryDirectory(prefix='coinglass-cycle-') as tmp:
            await QueueDrain(store,held,row,Path(tmp),width,fixed_symbols,report=report).run()
        return 'completed'
    finally:
        await asyncio.to_thread(held.close)
