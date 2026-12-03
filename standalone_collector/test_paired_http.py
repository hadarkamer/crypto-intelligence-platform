"""Postgres and loopback HTTP regression for both wire contracts. No source/provider access."""
import asyncio
from datetime import datetime, timezone
import os
from pathlib import Path
import sys
import shutil
import socket
import subprocess
import tempfile
import unittest
from unittest.mock import AsyncMock, patch
from uuid import uuid4

from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer

HERE = Path(__file__).resolve().parent
sys.path.insert(0,str(HERE/'runtime'))
from collection_bridge import JobStore, register_collection_routes
import scoped_http
import scoped_worker


class ProtocolHTTP(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        cluster=Path(self.temp.name)/'db'
        initdb, pgctl=shutil.which('initdb'),shutil.which('pg_ctl')
        if not initdb or not pgctl: self.skipTest('Local PostgreSQL binaries required')
        password=uuid4().hex
        pwfile=Path(self.temp.name)/'password'
        pwfile.write_text(password)
        subprocess.run([initdb,'-D',str(cluster),'-A','scram-sha-256','-U','test','--pwfile',str(pwfile)],
                       check=True,capture_output=True)
        pwfile.unlink()
        with socket.socket(socket.AF_INET,socket.SOCK_STREAM) as sock:
            sock.bind(('127.0.0.1',0))
            port=sock.getsockname()[1]
        subprocess.run([pgctl,'-D',str(cluster),'-l',str(Path(self.temp.name)/'pg.log'),'-o',
                        f"-c unix_socket_directories='' -c listen_addresses='127.0.0.1' -p {port}",'-w','start'],
                       check=True,capture_output=True)
        self.addCleanup(subprocess.run,[pgctl,'-D',str(cluster),'-m','immediate','-w','stop'],check=True,capture_output=True)
        self.store=JobStore(f'host=127.0.0.1 port={port} user=test password={password} dbname=postgres')
        self.token = 'x' * 40
        self.auth = {'Authorization':'Bearer ' + self.token}
        self.ready = patch.object(scoped_worker,'available',return_value=True).start()
        self.gate = patch.object(scoped_worker,'account_status',new=AsyncMock(return_value={'code':'ready'})).start()
        self.wake = patch.object(scoped_worker,'wake').start()
        self.addCleanup(patch.stopall)
        # Start from the deployed three-range DDL, including its old global index.
        with self.store.connect() as c:
            c.execute("""CREATE TABLE public.ai_collection_bridge_jobs (
                id uuid PRIMARY KEY,timeframe text NOT NULL CHECK(timeframe IN ('12H','24H','48H')),
                heatmap_model integer NOT NULL DEFAULT 1 CHECK(heatmap_model IN (1,2,3)),
                status text NOT NULL CHECK(status IN ('queued','running','ready','failed')),
                created_at timestamptz NOT NULL DEFAULT now(),started_at timestamptz,
                finished_at timestamptz,result jsonb,image_png bytea,error_code text)""")
            c.execute("""CREATE UNIQUE INDEX ai_collection_bridge_one_active_model_tf ON
                        public.ai_collection_bridge_jobs(heatmap_model,timeframe) WHERE status IN ('queued','running')""")
        self.store.initialize()
        app = web.Application(client_max_size=2048)
        register_collection_routes(app,store=self.store,token=self.token,enabled=True,start_worker=False)
        self.client = TestClient(TestServer(app))
        await self.client.start_server()
        self.addAsyncCleanup(self.client.close)
        self.url='/api/collection/model1/jobs'
        self.cycle=str(uuid4())

    def fixed(self,symbol,tf):
        return {'request_id':str(uuid4()),'fixed_cycle_id':self.cycle,'timeframe':tf,'symbol':symbol,'attempt':1}

    async def post(self,body,expected=202):
        response=await self.client.post(self.url,json=body,headers=self.auth)
        result=await response.json()
        self.assertEqual(response.status,expected,result)
        return result

    async def test_routes_queue_and_restarts(self):
        legacy={'request_id':str(uuid4()),'timeframe':'12H'}
        old=await self.post(legacy)
        self.assertNotIn('symbol',old)
        self.assertEqual(await self.post(legacy),old)
        btc,eth=self.fixed('BTC','12H'),self.fixed('ETH','12H')
        new=await self.post(btc)
        other=await self.post(eth)
        week=await self.post(self.fixed('BTC','1W'))
        self.assertEqual(week['timeframe'],'1W')
        r=await self.post({'request_id':str(uuid4()),'timeframe':'1W'},400)
        self.assertEqual(r['error']['code'],'unsupported_timeframe')
        self.assertEqual((await self.post(dict(btc,request_id=legacy['request_id']),409))['error']['code'],'idempotency_conflict')
        self.assertEqual((await self.post(dict(legacy,request_id=btc['request_id']),409))['error']['code'],'idempotency_conflict')
        self.assertEqual((await self.post(self.fixed('ETH','12H'),409))['error']['code'],'idempotency_conflict')
        self.assertEqual(await self.post(btc),new)
        self.store.initialize()
        owner,job=self.store.claim()
        self.assertEqual(str(job['id']),old['job_id'])
        self.store.finish(job['id'],None,None,'test_done')
        owner.close()
        self.assertIsNone(self.store.claim())
        result={'source':'local-test-only','captured_at':datetime.now(timezone.utc).isoformat()}
        from psycopg.types.json import Jsonb
        with self.store.connect() as c:
            c.execute("""UPDATE public.ai_collection_bridge_jobs SET status='ready',result=%s,image_png=%s
                         WHERE id=%s""",(Jsonb(result),b'png',new['job_id']))
        exact=await self.client.get(self.url+'/'+new['job_id'],headers=self.auth)
        self.assertEqual((await exact.json())['result'],result)
        for name in ('','/evidence'):
            wrong=await self.client.get(self.url+'/'+new['job_id']+name+'?symbol=ETH',headers=self.auth)
            self.assertEqual(wrong.status,404)
        image=await self.client.get(self.url+'/'+new['job_id']+'/evidence',headers=self.auth)
        self.assertEqual(await image.read(),b'png')
        eth_url=self.url+'/'+other['job_id']
        self.assertEqual((await self.client.get(eth_url,headers=self.auth)).status,404)
        self.assertEqual((await self.client.get(eth_url+'?symbol=ETH',headers=self.auth)).status,200)
        self.assertEqual((await self.client.get(self.url+'/latest?timeframe=12H',headers=self.auth)).status,404)
        self.assertEqual((await self.client.get(self.url+'/latest?timeframe=12H&symbol=ETH',headers=self.auth)).status,404)

    async def test_missing_receipt_table_does_not_erase_the_two_launch_budget(self):
        from numeric_inputs import scoped_dispatch as dispatch
        head=await self.post(self.fixed('BTC','12H'))
        first=dispatch.reserve(self.store)
        self.assertEqual(first[:2],(head['job_id'],self.cycle))
        # PostgreSQL is still able to persist scope and job state while the evidence relation is unavailable.
        with self.store.connect() as c:
            c.execute('ALTER TABLE public.ai_collection_bridge_evidence RENAME TO fixture_hidden_evidence')
        reason={'returncode':1,'reason':'database_error','sqlstate':'42P01','last_completed_stage':'owner_acquired'}
        dispatch.settle(self.store,first,reason)
        self.assertIsNone(dispatch.reserve(self.store))
        await self.post(self.fixed('ETH','24H'))
        with self.store.connect() as c:
            c.execute("UPDATE public.ai_collection_bridge_jobs SET fixed_worker_guard=fixed_worker_guard||'{\"due\":0}'::jsonb WHERE id=%s",(head['job_id'],))
        second=dispatch.reserve(self.store)
        self.assertEqual(first[:2],second[:2])
        self.assertNotEqual(first[2],second[2])
        dispatch.settle(self.store,second,reason)
        self.assertFalse(scoped_worker.pending(self.store))
        with self.store.connect() as c:
            g=c.execute("SELECT fixed_worker_guard AS g FROM public.ai_collection_bridge_jobs WHERE id=%s",(head['job_id'],)).fetchone()['g']
            self.assertEqual((g['state'],g['attempts'],g['last']),('stopped',2,reason))
            self.assertFalse(dispatch.resume(c,str(uuid4())))
            c.execute("""UPDATE public.ai_collection_bridge_jobs SET fixed_worker_guard=jsonb_set(fixed_worker_guard,
                '{stopped_at}',to_jsonb(extract(epoch FROM clock_timestamp())-4000)) WHERE id=%s""",(head['job_id'],))
            self.assertTrue(dispatch.resume(c,self.cycle))
            self.assertFalse(dispatch.resume(c,self.cycle))
            credit=c.execute("SELECT (fixed_worker_guard->>'paused_seconds')::numeric AS v FROM public.ai_collection_bridge_jobs WHERE id=%s",(head['job_id'],)).fetchone()['v']
            self.assertGreaterEqual(credit,4000)
        self.assertTrue(scoped_worker.pending(self.store))
        with self.store.connect() as c:
            c.execute('ALTER TABLE public.fixture_hidden_evidence RENAME TO ai_collection_bridge_evidence')

    async def test_stopped_scope_keeps_target_idempotence_and_releases_independent_heads(self):
        import json
        from numeric_inputs import scoped_dispatch as dispatch
        first_body=self.fixed('BTC','12H')
        old=await self.post(first_body)
        with self.store.connect() as c:
            c.execute("UPDATE public.ai_collection_bridge_jobs SET fixed_worker_guard=%s::jsonb WHERE id=%s",
                      (json.dumps({'state':'stopped','attempts':2,'stopped_at':1}),old['job_id']))
        self.assertEqual((await self.post(first_body))['job_id'],old['job_id'])
        self.assertEqual((await self.post(self.fixed('BTC','12H'),409))['error']['code'],'idempotency_conflict')
        self.cycle=str(uuid4())
        allowed=await self.post(self.fixed('BTC','12H'))
        self.assertNotEqual(old['job_id'],allowed['job_id'])
        eligible=dispatch.reserve(self.store)
        self.assertEqual(eligible[:2],(allowed['job_id'],self.cycle))
        self.cycle=str(uuid4())
        self.assertEqual((await self.post(self.fixed('BTC','12H'),409))['error']['code'],'map_in_progress')

    async def test_admission_requires_auth_and_canonical_ready(self):
        body=self.fixed('BTC','12H')
        response=await self.client.post(self.url,json=body)
        self.assertEqual(response.status,401)
        self.gate.assert_not_awaited()
        self.gate.return_value={'code':'source_rate_limited','retry_after_seconds':7200}
        denied=(await self.post(body,429))['error']
        self.assertEqual(denied['code'],'source_rate_limited')
        self.assertEqual(denied['retry_after_seconds'],7200)
        self.wake.assert_not_called()
        with self.store.connect() as c:
            self.assertEqual(c.execute('SELECT count(*) AS n FROM public.ai_collection_bridge_jobs').fetchone()['n'],0)
        self.gate.return_value={'code':'ready'}
        admitted=await self.post(body)
        self.gate.return_value={'code':'source_login_required'}
        self.assertEqual(await self.post(body),admitted)
        self.assertEqual(self.wake.call_count,1)
        self.assertEqual((await self.post(self.fixed('ETH','12H'),409))['error']['code'],'source_login_required')

    async def test_health_split(self):
        # Test both health routes with an isolated store and no source workers running.
        import app
        values={'DATABASE_URL':self.store.dsn,'COINGLASS_COOKIE_HEADER':'synthetic=fixture',
                'OPENAI_API_KEY':'not-a-key','COLLECTION_BRIDGE_ENABLED':'true',
                'COINGLASS_COLLECTOR_TOKEN':self.token}
        async def dormant(_):
            await asyncio.sleep(60)
        with patch.dict(os.environ,values), patch.object(app,'run_worker',dormant),patch.object(scoped_worker,'run',dormant):
            async with TestClient(TestServer(app.create_app())) as client:
                normal=await (await client.get('/health')).json()
                self.assertEqual(normal['numeric_reader'],'displayed-hover.v1')
                self.assertEqual(normal['selection_policy'],'prominent_right_edge.v1')
                self.assertEqual(normal['supported_timeframes'],['12H','24H','48H'])
                self.assertNotIn('fixed_cycle_id_supported',normal)
                self.assertEqual((await client.get('/health?fixed_cycle=btc-eth')).status,401)
                url='/health?fixed_cycle=btc-eth'
                enabled=await (await client.get(url,headers=self.auth)).json()
                self.assertTrue(enabled['fixed_cycle_id_supported'])
                self.assertTrue(enabled['requested_targets_supported'])
                self.assertEqual(enabled['basic_profiles']['symbols'],['BTC','ETH','SOL','ZEC','HYPE'])
                self.gate.return_value={'code':'source_login_required'}
                self.assertFalse((await (await client.get(url,headers=self.auth)).json())['fixed_cycle_id_supported'])
                self.gate.return_value={'code':'map_in_progress','active_fixed_cycle':True}
                self.assertTrue((await (await client.get(url,headers=self.auth)).json())['fixed_cycle_id_supported'])
                self.gate.return_value={'code':'map_in_progress','active_fixed_cycle':False}
                self.assertFalse((await (await client.get(url,headers=self.auth)).json())['fixed_cycle_id_supported'])
                self.gate.return_value={'code':'ready'}
                self.ready.return_value=False
                disabled=await (await client.get(url,headers=self.auth)).json()
                self.assertFalse(disabled['ok'])
                self.assertFalse(disabled['fixed_cycle_id_supported'])

    async def test_regular_coin_button_admits_only_its_explicit_targets(self):
        from numeric_inputs import scoped_dispatch
        manifest = ['BTC:1:12H', 'BTC:1:24H', 'BTC:1:48H']
        requests = [dict(self.fixed('BTC', target.split(':')[-1]), requested_targets=manifest)
                    for target in manifest]
        # An arbitrary selected range can head a batch, including a one-row batch.
        first = await self.post(requests[1])
        self.assertIsNone(self.store.claim())
        reservation = scoped_dispatch.reserve(self.store)
        self.assertEqual(reservation[:2], (first['job_id'], self.cycle))
        await self.post(requests[2])
        await self.post(requests[0])
        self.assertEqual((await self.post(requests[1]))['job_id'], first['job_id'])
        await self.post(dict(requests[1], request_id=str(uuid4()), timeframe='1W'), 400)
        await self.post(dict(requests[0], requested_targets=None), 400)
        await self.post(dict(requests[0], request_id=str(uuid4()), requested_targets=manifest[:1]), 409)
        with self.store.connect() as c:
            rows = c.execute("""SELECT symbol,heatmap_model,timeframe,followup_of,followup_targets
                               FROM public.ai_collection_bridge_jobs WHERE fixed_cycle_id=%s""",
                             (self.cycle,)).fetchall()
        self.assertEqual(len(rows), 3)
        self.assertEqual({(r['symbol'], r['heatmap_model'], r['timeframe']) for r in rows},
                         {('BTC', 1, tf) for tf in ('12H', '24H', '48H')})
        self.assertTrue(all(r['followup_of'] is None and r['followup_targets'] == manifest for r in rows))
        self.cycle = str(uuid4())
        single = dict(self.fixed('ETH', '24H'), requested_targets=['ETH:1:24H'])
        job = await self.post(single)
        self.assertEqual((await self.post(single))['job_id'], job['job_id'])

    async def test_sol_uses_one_lane_for_the_full_manifest_and_sparse_completion(self):
        await self.assert_dedicated_coin_uses_one_lane('SOL')

    async def test_zec_uses_one_lane_for_the_full_manifest_and_sparse_completion(self):
        await self.assert_dedicated_coin_uses_one_lane('ZEC')

    async def test_hype_uses_one_lane_for_the_full_manifest_and_sparse_completion(self):
        await self.assert_dedicated_coin_uses_one_lane('HYPE')

    async def assert_dedicated_coin_uses_one_lane(self, coin):
        import threading
        from types import SimpleNamespace
        from importlib import import_module
        from numeric_inputs import scoped_dispatch
        order = [(model, tf) for model in (1,2,3) for tf in scoped_http.TIMEFRAMES]
        manifest = [f'{coin}:{model}:{tf}' for model, tf in order]
        root = self.cycle
        async def submit(model, body, status=202):
            r = await self.client.post(f'/api/collection/model{model}/jobs', json=body, headers=self.auth)
            result = await r.json()
            self.assertEqual(r.status, status, result)
            return result
        self.assertEqual((await submit(1,self.fixed(coin,'12H'),400))['error']['code'],'invalid_fixed_cycle')
        await submit(1,dict(self.fixed(coin,'12H'),requested_targets=manifest,parallel_models=True),400)
        await submit(1,dict(self.fixed(coin,'12H'),requested_targets=[*manifest,'BTC:1:12H']),400)
        for model, tf in order:
            await submit(model,dict(self.fixed(coin,tf),requested_targets=manifest))
        paths = [str(HERE/'numeric_integration'),str(HERE/'numeric_inputs'),*sys.path]
        with patch.object(sys,'path',paths):
            worker = import_module('modern_map_cycle')
            import scoped_entry
        source_reads = []
        fail_once = {(coin,2,'24H')}
        async def local_source(drain, index, row):
            target = row['symbol'],row['heatmap_model'],row['timeframe']
            source_reads.append((drain.width,index,*target))
            if target in fail_once:
                fail_once.remove(target)
                raise worker.StageFailure('source_not_readable')
            return {'fixture':'verified-local'},b'fixture'
        settings = {'COINGLASS_VERIFIED_SYMBOLS':f'BTC,ETH,{coin}','COINGLASS_CYCLE_FIXED_SYMBOLS':'BTC,ETH','COINGLASS_CYCLE_TABS':'2'}

        async def drain(cycle):
            owner = scoped_dispatch.reserve(self.store)
            self.assertEqual(owner[1],cycle)
            with patch.object(sys,'path',paths),patch.dict(os.environ,settings), \
                 patch.object(worker.ManagedSession,'from_environment',return_value=SimpleNamespace(connection_guard=threading.RLock())), \
                 patch.object(scoped_entry,'canonical_status',return_value={'code':'ready'}), \
                 patch.object(worker.QueueDrain,'process',local_source):
                self.assertEqual(await asyncio.wait_for(worker.run_scoped_cycle(self.store,cycle,owner[2]),8),'completed')
            scoped_dispatch.settle(self.store,owner,{'reason':'completed','returncode':0})

        await drain(root)
        self.assertEqual(source_reads,[(1,0,coin,model,tf) for model, tf in order])
        failed = [job for job in scoped_http.cycle_history(self.store,root) if job['status']=='failed']
        self.assertEqual([(job['model'],job['timeframe']) for job in failed],[(2,'24H')])
        self.cycle = str(uuid4())
        await submit(2,dict(self.fixed(coin,'24H'),followup_of=root,followup_targets=[f'{coin}:2:24H']))
        await drain(self.cycle)
        self.assertEqual(source_reads[12:],[(1,0,coin,2,'24H')])
        self.assertEqual(scoped_http.cycle_history(self.store,self.cycle)[0]['status'],'ready')

    async def test_followup_of_ordinary_batch_is_limited_to_original_declared_maps(self):
        root = self.cycle
        original_targets = ['BTC:1:12H','BTC:1:24H','BTC:1:48H']
        originals = [await self.post(dict(self.fixed('BTC',tf),requested_targets=original_targets))
                     for tf in ('12H','24H','48H')]
        with self.store.connect() as c:
            c.execute("UPDATE public.ai_collection_bridge_jobs SET status='failed',finished_at=now() WHERE fixed_cycle_id=%s",(root,))
        _, plan = scoped_http._cycle_history_with_scope(self.store, root)
        self.assertEqual(plan, {'followup_of':None,'requested_targets':original_targets})
        self.cycle = str(uuid4())
        follow = dict(self.fixed('BTC','24H'),followup_of=root,followup_targets=['BTC:1:24H'])
        new = await self.post(follow)
        self.assertEqual((await self.post(follow))['job_id'],new['job_id'])
        self.assertNotIn(new['job_id'],[r['job_id'] for r in originals])
        child = self.cycle
        self.cycle = str(uuid4())
        outside = dict(self.fixed('ETH','24H'),followup_of=root,followup_targets=['ETH:1:24H'])
        self.assertEqual((await self.post(outside,409))['error']['code'],'invalid_fixed_cycle')
        chained = dict(self.fixed('BTC','12H'),followup_of=child,followup_targets=['BTC:1:12H'])
        self.assertEqual((await self.post(chained,409))['error']['code'],'invalid_fixed_cycle')
        self.assertEqual(len(scoped_http.cycle_history(self.store,child)),1)

    async def test_sparse_eth_only_uses_existing_queue_and_preserves_ownership(self):
        import threading
        from types import SimpleNamespace
        from numeric_inputs import scoped_dispatch
        from importlib import import_module
        paths = [str(HERE/'numeric_integration'),str(HERE/'numeric_inputs'),*sys.path]
        with patch.object(sys,'path',paths):
            cycle_worker = import_module('modern_map_cycle')
            import scoped_entry
        parent = str(uuid4())
        model3 = '/api/collection/model3/jobs'
        manifest = ['ETH:3:1W']
        body = dict(self.fixed('ETH','1W'),followup_of=parent,followup_targets=manifest)
        async def submit(value,status=202):
            r = await self.client.post(model3,json=value,headers=self.auth)
            payload = await r.json()
            self.assertEqual(r.status,status,payload)
            return payload
        full_waiting = await self.post(self.fixed('ETH','48H'))
        self.assertIsNone(scoped_dispatch.reserve(self.store))  # Normal range waits for its original BTC head.
        self.cycle = body['fixed_cycle_id'] = str(uuid4())
        responses = await asyncio.gather(submit(body),submit(body))
        self.assertEqual(responses[0]['job_id'],responses[1]['job_id'])
        await submit(dict(body,request_id=str(uuid4())),409)
        await submit(dict(body,followup_of=str(uuid4())),409)
        await submit(dict(body,followup_targets=['ETH:3:48H']),400)
        await submit(dict(body,followup_of=body['fixed_cycle_id']),400)
        await submit(dict(body,request_id=str(uuid4()),timeframe='48H',followup_targets=['ETH:3:48H','ETH:3:1W']),409)
        self.assertIsNone(self.store.claim())  # The legacy worker never takes the sparse job.
        reservation = scoped_dispatch.reserve(self.store)
        self.assertEqual(reservation[:2],(responses[0]['job_id'],self.cycle))
        source_reads = []
        async def local_source(self, index, row):
            source_reads.append((index,row['symbol'],row['heatmap_model'],row['timeframe'],str(row['id'])))
            return {'fixture':'verified-local'},b'fixture'
        settings = {'COINGLASS_VERIFIED_SYMBOLS':'BTC,ETH','COINGLASS_CYCLE_FIXED_SYMBOLS':'BTC,ETH','COINGLASS_CYCLE_TABS':'2'}
        with patch.object(sys,'path',paths),patch.dict(os.environ,settings), \
             patch.object(cycle_worker.ManagedSession,'from_environment',return_value=SimpleNamespace(connection_guard=threading.RLock())), \
             patch.object(scoped_entry,'canonical_status',return_value={'code':'ready'}), \
             patch.object(cycle_worker.QueueDrain,'process',local_source):
            result = await asyncio.wait_for(cycle_worker.run_scoped_cycle(self.store,self.cycle,reservation[2]),5)
        self.assertEqual(result,'completed')
        self.assertEqual(source_reads,[(1,'ETH',3,'1W',responses[0]['job_id'])])
        scoped_dispatch.settle(self.store,reservation,{'reason':'completed','returncode':0})
        replay = await submit(body,200)
        self.assertEqual(replay['status'],'ready')
        another = dict(body,fixed_cycle_id=str(uuid4()),request_id=str(uuid4()))
        self.assertEqual((await submit(another,409))['error']['job_id'],replay['job_id'])
        late_original = dict(self.fixed('ETH','1W'),fixed_cycle_id=parent)
        self.assertEqual((await submit(late_original,409))['error']['code'],'cycle_closed')
        with self.store.connect() as c:
            self.assertEqual(c.execute("SELECT count(*) AS n FROM public.ai_collection_bridge_jobs WHERE fixed_cycle_id=%s",(self.cycle,)).fetchone()['n'],1)
            self.assertEqual(c.execute("SELECT status FROM public.ai_collection_bridge_jobs WHERE id=%s",(full_waiting['job_id'],)).fetchone()['status'],'queued')

    async def test_cycle_history_is_read_only_and_projects_bound_failure_codes(self):
        import app
        from psycopg.types.json import Jsonb
        body = self.fixed('ETH','24H')
        job = await self.post(body)
        original = dict(run_id=job['job_id'],identity={'symbol':'ETH','heatmap_model':1,'timeframe':'24H','mode':'Coin'},
                        failure={'name':'basic_verified_price_axis','condition':'StageFailure'},
                        basic_opening_axis_motion={'status':'failed','condition':'source_timeout'},
                        private_data='never return this field')
        with self.store.connect() as c:
            c.execute("UPDATE public.ai_collection_bridge_jobs SET status='failed',error_code='source_not_readable',finished_at=now() WHERE id=%s",(job['job_id'],))
            c.execute("INSERT INTO public.ai_collection_bridge_evidence(job_id,diagnostic) VALUES(%s,%s)",(job['job_id'],Jsonb({'measured_btc_partial_v1':original})))
        settings={'DATABASE_URL':self.store.dsn,'COINGLASS_COOKIE_HEADER':'synthetic=fixture',
                  'OPENAI_API_KEY':'fixture','COLLECTION_BRIDGE_ENABLED':'true','COINGLASS_COLLECTOR_TOKEN':self.token}
        async def dormant(_):
            await asyncio.sleep(60)
        with patch.dict(os.environ,settings), patch.object(app,'run_worker',dormant),patch.object(scoped_worker,'run',dormant):
            async with TestClient(TestServer(app.create_app())) as client:
                url='/v1/fixed-cycles/'+self.cycle
                self.assertEqual((await client.get(url)).status,401)
                self.assertEqual((await client.get('/v1/fixed-cycles/'+str(uuid4()),headers=self.auth)).status,404)
                self.assertEqual((await client.get('/v1/fixed-cycles/bad',headers=self.auth)).status,400)
                response=await client.get(url,headers=self.auth)
                self.assertEqual(response.status,200)
                value=await response.json()
                r,=value['jobs']
                self.assertEqual((r['job_id'],r['error_stage'],r['error_reason']),(job['job_id'],'basic_opening_axis_motion','source_timeout'))
                self.assertNotIn('private_data',str(value))
                # A matching closing-stage alert points to the phase that spent its slot.
                # A subsequent change of source epoch must retain its own reason.
                for stage, reason, expected_stage in [
                    ('basic_closing_price_axis','vision_provider_timeout','basic_closing_axis_motion'),
                    ('basic_closing_price_axis','vision_unknown','basic_closing_visual_intervention'),
                    ('basic_verify_closing_market','closing_column_changed','basic_verify_closing_market'),
                ]:
                    changed = dict(original, failure={'name':stage,'condition':reason},
                        basic_closing_axis_motion={'status':'failed','condition':'vision_provider_timeout'},
                        basic_closing_visual_intervention={'status':'failed','condition':'vision_unknown'})
                    with self.store.connect() as c:
                        c.execute("UPDATE public.ai_collection_bridge_evidence SET diagnostic=%s WHERE job_id=%s",
                                  (Jsonb({'measured_btc_partial_v1':changed}), job['job_id']))
                    projected = (await (await client.get(url,headers=self.auth)).json())['jobs'][0]
                    self.assertEqual((projected['error_stage'],projected['error_reason']), (expected_stage,reason))
                # An unrelated partial cannot attribute a cause to this job.
                with self.store.connect() as c:
                    c.execute("UPDATE public.ai_collection_bridge_evidence SET diagnostic=jsonb_set(diagnostic,'{measured_btc_partial_v1,identity,symbol}','\"BTC\"') WHERE job_id=%s",(job['job_id'],))
                second=(await (await client.get(url,headers=self.auth)).json())['jobs'][0]
                self.assertIsNone(second['error_reason'])
                self.assertEqual(second['error_code'],'source_not_readable')

    async def test_sparse_subset_of_both_lanes_respects_order_and_skipped_positions(self):
        import threading
        from types import SimpleNamespace
        from numeric_inputs import scoped_dispatch
        from importlib import import_module
        targets = ['BTC:2:1W','BTC:3:12H','ETH:1:12H','ETH:1:24H','ETH:2:1W','ETH:3:12H']
        original, jobs = str(uuid4()), {}
        # Interleave and deliberately submit out of order, without BTC/1/12H in either cycle.
        for key in reversed(targets):
            symbol,model,tf = key.split(':')
            body = dict(self.fixed(symbol,tf),followup_of=original,followup_targets=targets)
            response = await self.client.post(f'/api/collection/model{model}/jobs',json=body,headers=self.auth)
            self.assertEqual(response.status,202)
            jobs[key] = (await response.json())['job_id']
        reservation = scoped_dispatch.reserve(self.store)
        paths = [str(HERE/'numeric_integration'),str(HERE/'numeric_inputs'),*sys.path]
        settings = {'COINGLASS_VERIFIED_SYMBOLS':'BTC,ETH','COINGLASS_CYCLE_FIXED_SYMBOLS':'BTC,ETH','COINGLASS_CYCLE_TABS':'2'}
        reads = [[],[]]
        with patch.object(sys,'path',paths),patch.dict(os.environ,settings):
            worker=import_module('modern_map_cycle')
            import scoped_entry
            async def local_source(_,index,row):
                key = f"{row['symbol']}:{row['heatmap_model']}:{row['timeframe']}"
                self.assertEqual(str(row['id']),jobs[key])
                reads[index].append(key)
                if key=='ETH:1:12H':
                    raise worker.StageFailure('source_not_readable')
                return {'fixture':key},b'fixture'
            with patch.object(worker.ManagedSession,'from_environment',return_value=SimpleNamespace(connection_guard=threading.RLock())), \
                 patch.object(scoped_entry,'canonical_status',return_value={'code':'ready'}),patch.object(worker.QueueDrain,'process',local_source):
                self.assertEqual(await asyncio.wait_for(worker.run_scoped_cycle(self.store,self.cycle,reservation[2]),5),'completed')
        self.assertEqual(reads,[targets[:2],targets[2:]])
        rows = scoped_http.cycle_history(self.store,self.cycle)
        self.assertEqual(len(rows),6)
        self.assertEqual([r['job_id'] for r in rows if r['status']=='failed'],[jobs['ETH:1:12H']])
        self.assertEqual(sum(r['status']=='ready' for r in rows),5)

    async def test_parallel_coin_routes_each_model_to_its_own_lane(self):
        from importlib import import_module
        import threading
        from types import SimpleNamespace

        from numeric_inputs import scoped_dispatch

        ranges = ('12H', '24H', '48H', '1W')
        targets = [f'ETH:{model}:{tf}' for model in (1, 2, 3) for tf in ranges]
        jobs = {}
        for key in reversed(targets):
            symbol, model, tf = key.split(':')
            body = dict(self.fixed(symbol, tf), requested_targets=targets, parallel_models=True)
            response = await self.client.post(f'/api/collection/model{model}/jobs', json=body, headers=self.auth)
            self.assertEqual(response.status, 202, await response.json())
            jobs[key] = (await response.json())['job_id']
        # A client cannot change the lane arrangement after the first admission.
        wrong = dict(self.fixed('ETH', '12H'), requested_targets=targets)
        await self.post(wrong, 409)
        reservation = scoped_dispatch.reserve(self.store)

        paths = [str(HERE/'numeric_integration'), str(HERE/'numeric_inputs'), *sys.path]
        settings = {'COINGLASS_VERIFIED_SYMBOLS': 'BTC,ETH',
                    'COINGLASS_CYCLE_FIXED_SYMBOLS': 'BTC,ETH', 'COINGLASS_CYCLE_TABS': '2'}
        reads = [[], [], []]
        first_models = set()
        first_wave = asyncio.Event()
        with patch.object(sys, 'path', paths), patch.dict(os.environ, settings):
            worker = import_module('modern_map_cycle')
            entry = import_module('scoped_entry')

            async def local_source(_, index, row):
                key = f"{row['symbol']}:{row['heatmap_model']}:{row['timeframe']}"
                self.assertEqual(str(row['id']), jobs[key])
                reads[index].append(key)
                if row['timeframe'] == '12H':
                    first_models.add(row['heatmap_model'])
                    if len(first_models) == 3:
                        first_wave.set()
                    await first_wave.wait()
                if key == 'ETH:2:24H':
                    raise worker.StageFailure('source_not_readable')
                return {'fixture': key}, b'fixture'

            owner = SimpleNamespace(connection_guard=threading.RLock())
            with patch.object(worker.ManagedSession, 'from_environment', return_value=owner), \
                 patch.object(entry, 'canonical_status', return_value={'code': 'ready'}), \
                 patch.object(worker.QueueDrain, 'process', local_source):
                self.assertEqual(await asyncio.wait_for(
                    worker.run_scoped_cycle(self.store, self.cycle, reservation[2]), 8), 'completed')
        self.assertEqual(reads, [targets[:4], targets[4:8], targets[8:]])
        rows = scoped_http.cycle_history(self.store, self.cycle)
        self.assertEqual(len(rows), 12)
        self.assertEqual([r['job_id'] for r in rows if r['status'] == 'failed'], [jobs['ETH:2:24H']])
        self.assertEqual(sum(r['status'] == 'ready' for r in rows), 11)
