"""Actual PostgreSQL manager and final safety proof; only venue I/O is fake.

Run unchanged on the production base with XRP_SOL_EXPECT_BASELINE=1, then on
the candidate without that flag. XRP stays open/unprotected in both runs.
"""
from copy import deepcopy
from decimal import Decimal
import json
import os
import time
import unittest
from unittest.mock import patch

from . import fill_wakeups as wake, formula_accounting, position_recovery as recovery
from .experimental_execution_runtime import _lane
import resource
from approved_alert_fixtures import formula_alert
from .experimental_live_safety import LiveSafetyProvider, IndependentProtectionSupervisor
from .filled_dispatch_store import DispatchStore
from . import request_budget
from . import test_recovery_isolation_postgres as fixture


@unittest.skipUnless(fixture.CI, 'Requires disposable loopback PostgreSQL')
class XrpSolDispatchIsolationTests(unittest.TestCase):
    metrics = []
    setUp = fixture.RecoveryIsolationPostgresTests.setUp
    tearDownClass = classmethod(fixture.RecoveryIsolationPostgresTests.tearDownClass.__func__)
    signal = fixture.RecoveryIsolationPostgresTests.signal

    def tick(self,wait_ms=0):
        try:return fixture.RecoveryIsolationPostgresTests.tick(self,wait_ms)
        finally:self.cycle_metrics[-1]['peak_rss_kib']=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss

    def tearDown(self):
        fixture.RecoveryIsolationPostgresTests.tearDown(self)
        self.metrics[-1]['venue_actions']=[dict(symbol=r['proposal']['symbol'],
            operation=r['proposal']['operation'],leg=r['proposal']['leg'],request_id=r['request_id'])
            for r in self.fx.oracle.requests]
        self.metrics[-1]['durable_requests']=[dict(symbol=r['proposal']['symbol'],
            leg=r['proposal']['leg'],phase=r['phase'],reason=r.get('unsent_reason'))
            for r in self.fx.store.load()['requests'].values()]

    def real_safety(self):
        self.legacy = DispatchStore(self.fx.store.journal)
        self.feed = wake.FillWakeups(self.fx.release['routes'], clock=lambda:self.fx.oracle.now()/1000)
        self.safety = LiveSafetyProvider(feed=self.feed, legacy_store=self.legacy,
            experimental_store=self.fx.store, release_loader=lambda:deepcopy(self.fx.release),
            clock=self.fx.oracle.now)
        self.fx.provider.legacy_store = self.legacy
        self.fx.provider.safety = self.safety
        if os.environ.get('XRP_SOL_REAL_LATENCY')=='1' and not getattr(self.fx.raw,'delayed',False):
            raw_read,raw_lookup=self.fx.raw.read,self.fx.raw.lookup
            def delayed(call,*args,**kwargs):
                time.sleep(self.read_latency_ms/1000)
                return call(*args,**kwargs)
            self.fx.raw.read=lambda *a,**kw:delayed(raw_read,*a,**kw)
            self.fx.raw.lookup=lambda *a,**kw:delayed(raw_lookup,*a,**kw)
            self.fx.raw.delayed=True
        self.supervisor = IndependentProtectionSupervisor(self.fx.worker, self.safety)
        for account in self.fx.release['routes'].values():
            generation = self.feed._opened(account)
            for channel in wake.CHANNELS:
                self.feed._receive(account, generation, json.dumps(dict(channel='subscriptionResponse',
                    data=dict(method='subscribe',subscription=dict(type=channel,user=account)))))
            self.feed._receive(account,generation,json.dumps(dict(channel='userFills',
                data=dict(user=account,isSnapshot=True,fills=[]))))
        # Keep the actual supervisor thread alive, serialize its pass with the
        # actual primary ticks. No fabricated health or admission result.
        self.supervisor._pass_lock.acquire()
        self.supervisor.start()
        self.addCleanup(self.supervisor.stop)
        self.addCleanup(self.supervisor._pass_lock.release)

    def open_xrp(self, *, pause=True):
        self.xrp = self.open_unprotected_position('xrp_liquidity_inverse', pause=pause)

    def open_unprotected_position(self, family, *, pause=True):
        self.real_safety()
        # The public market snapshot can be reused when the second signal arrives.
        self.fx.oracle.mark.update({_lane(self.account, 'SOL'): '65.469',
                                    _lane(self.account, 'XRP'): '100'})
        msg = self.signal(family, cycle='unprotected-position')
        cid, symbol = msg['occurrence_id'], msg['symbol']
        self.fx.seed(msg)
        self.assertEqual(self.tick().get('operation'),'ENTRY')
        oid = self.fx.oracle.oid('ENTRY')
        order = self.fx.oracle.orders[oid]['view']['wire_order']
        self.fx.oracle.fill(oid, order['s'], order['p'])
        verify = self.fx.port.context_loader
        def activity(request):
            generation = self.feed.health()['short_account']['generation']
            self.feed._receive(self.account,generation,json.dumps(dict(channel='orderUpdates',
                data=[dict(order=dict(coin=symbol,oid=int(oid)),status='filled',statusTimestamp=self.fx.oracle.now())])))
            return verify(request)
        with patch.object(self.fx.port,'context_loader',side_effect=activity):
            result = self.tick(1000)
        state = self.fx.store.load()
        exits = [r for r in state['requests'].values() if r['proposal']['operation'] == 'CREATE_EXIT']
        self.assertEqual(len(exits), 1, (result, state['blocked_lanes'], state['trades'][cid]))
        request = exits[0]
        self.assertEqual(request['phase'],'ABORTED_UNSENT')
        self.assertTrue(request['certified_unsent'])
        self.assertEqual(request['unsent_reason'],'ACCOUNT_ACTIVITY_CHANGED_REOBSERVE_BEFORE_EXIT')
        if not pause:
            return cid
        # A durable operator-review incident is fixture state, not a mocked
        # safety return. The simulated exchange keeps the filled position open.
        def wait(state):
            row = state['position_recovery'][cid]
            row['retryable'] = False
            recovery._finish(state,row,'WAITING',self.fx.oracle.now(),'ACTION_REQUIRES_REVIEW')
        self.fx.store.mutate(wait)
        self.tick(1000)
        self.assert_unprotected_waiting(cid, symbol)
        return cid

    def assert_xrp_waiting(self):
        self.assert_unprotected_waiting(self.xrp, 'XRP')

    def assert_unprotected_waiting(self, cid, symbol):
        state = self.fx.store.load()
        self.assertEqual(state['trades'][cid]['phase'], 'OPEN')
        self.assertEqual(state['trades'][cid]['account'], self.account)
        position = state['snapshots'][_lane(self.account, symbol)]['position_quantity']
        self.assertNotEqual(Decimal(position), 0)
        self.assertEqual(state['position_recovery'][cid]['phase'], 'WAITING')
        self.assertFalse(any(o['symbol']==symbol and o['leg']!='ENTRY'
                             for o in self.fx.oracle.orders.values()))

    def test_sol_reaches_final_transport_while_xrp_remains_unprotected(self):
        self.open_xrp()
        msg = self.signal('sol_sff1361',cycle='independent-sol')
        self.fx.seed(msg)
        contexts=[];load=self.fx.port.context_loader
        def capture(request):
            value=load(request);contexts.append(value);return value
        with patch.object(self.fx.port,'context_loader',side_effect=capture):result = self.tick(1000)
        self.assertTrue(contexts)
        self.assertTrue(any(p['position']['coin']=='XRP' and p['position']['szi']!='0'
                            for p in contexts[-1]['positions']['assetPositions']))
        state = self.fx.store.load()
        sol_requests = [r for r in state['requests'].values() if r['proposal']['symbol']=='SOL']
        self.assertEqual(len(sol_requests),1,(result,state['entry_decisions'],state['blocked_lanes']))  # reached durable dispatch attempt
        if os.environ.get('XRP_SOL_EXPECT_BASELINE')=='1':
            self.assertEqual(sol_requests[0]['phase'],'ABORTED_UNSENT')
            self.assertEqual(sol_requests[0]['unsent_reason'],'NEW_ENTRY_SAFETY_GATE_CLOSED')
            self.assertFalse(any(r['proposal']['symbol']=='SOL' for r in self.fx.oracle.requests))
            for _ in range(4): self.tick(1000)
            self.fx.ingest(msg);self.tick(1000)
        else:
            self.assertEqual(result.get('operation'),'ENTRY',result)
            oid = self.fx.oracle.oid('ENTRY')
            self.fx.oracle.fill(oid,self.fx.oracle.orders[oid]['view']['wire_order']['s'],self.fx.oracle.orders[oid]['view']['wire_order']['p'])
            for _ in range(4): self.tick(1000)
            sent = [r for r in self.fx.oracle.requests if r['proposal']['symbol']=='SOL']
            self.assertEqual([r['proposal']['leg'] for r in sent],['ENTRY','STOP','TAKE_PROFIT'])
            state = self.fx.store.load()
            self.assertTrue(all(r['phase']=='OBSERVED' for r in state['requests'].values()
                                if r['proposal']['symbol']=='SOL'))
            self.assertEqual(self.fx.ingest(msg)['status'],'DUPLICATE')
            self.tick(1000)
            self.assertEqual(len([r for r in self.fx.oracle.requests if r['proposal']['symbol']=='SOL']),3)
            self.assertFalse(self.safety._peers_protected(state,account=self.account))
            self.assertFalse(self.supervisor.health(account=self.account)['healthy'])
        self.assert_xrp_waiting()

    def test_xrp_reaches_final_transport_while_sol_remains_unprotected(self):
        sol = self.open_unprotected_position('sol_sff1361')
        msg = self.signal('xrp_liquidity_inverse', cycle='independent-xrp')
        self.fx.seed(msg)

        result = self.tick(1000)

        state = self.fx.store.load()
        sent = [r['proposal'] for r in self.fx.oracle.requests if r['proposal']['symbol'] == 'XRP']
        if os.environ.get('XRP_SOL_EXPECT_BASELINE') == '1':
            request = next(r for r in state['requests'].values() if r['proposal']['card_id'] == msg['occurrence_id'])
            self.assertEqual(request['phase'], 'ABORTED_UNSENT')
            self.assertEqual(request['unsent_reason'], 'NEW_ENTRY_SAFETY_GATE_CLOSED')
            self.assertEqual(sent, [])
        else:
            self.assertEqual(result.get('operation'), 'ENTRY', result)
            self.assertEqual([(p['card_id'], p['account'], p['leg']) for p in sent],
                             [(msg['occurrence_id'], self.account, 'ENTRY')])
            self.assertEqual(len(self.fx.http), 2)
            self.assertEqual(self.fx.http[-1]['action'], sent[0]['action'])
            trade = state['trades'][msg['occurrence_id']]
            entry, stop = (Decimal(trade['prices'][key]) for key in ('entry', 'stop'))
            risk = Decimal(trade['quantity']) * abs(stop - entry)
            self.assertGreater(risk, 0)
            self.assertLessEqual(risk, Decimal(trade['entry_risk']['planned_usd']))
        self.assert_unprotected_waiting(sol, 'SOL')

    def test_xrp_with_exhausted_risk_budget_stays_unsent_while_sol_is_unprotected(self):
        sol = self.open_unprotected_position('sol_sff1361')
        msg = self.signal('xrp_liquidity_inverse', cycle='exhausted-xrp')

        def exhaust_xrp_budget(state):
            state['formula_accounting']['portfolios'][msg['rule_id']] = dict(
                balance_usd='0', realized_net_usd=f'-{formula_accounting.INITIAL_USD}', revision=1)

        self.fx.store.mutate(exhaust_xrp_budget)
        self.fx.seed(msg)
        self.tick(1000)

        state = self.fx.store.load()
        self.assertEqual(state['entry_decisions'][msg['occurrence_id']]['reason'], 'FORMULA_CAPITAL_EXHAUSTED')
        self.assertFalse(any(r['proposal']['symbol'] == 'XRP' for r in state['requests'].values()))
        self.assertEqual(len(self.fx.http), 1)
        self.assert_unprotected_waiting(sol, 'SOL')

    def test_unknown_xrp_send_still_fences_account_until_reconciled(self):
        self.open_xrp(pause=False)
        if os.environ.get('XRP_SOL_EXPECT_BASELINE')=='1': return
        self.fx.drop_stop=True  # entered transport, no conclusive venue result
        self.tick(1000)
        self.restart()
        msg=self.signal('sol_sff1361');self.fx.seed(msg)
        for _ in range(3): self.tick(1000)
        self.assertFalse(any(r['proposal']['symbol']=='SOL' for r in self.fx.oracle.requests))
        self.assertEqual(sum(r['proposal']['operation']=='CREATE_EXIT' for r in self.fx.store.load()['requests'].values() if r['phase']!='ABORTED_UNSENT'),1)
        self.assertLessEqual(sum(r['proposal']['operation']=='EMERGENCY_CLOSE' for r in self.fx.oracle.requests),1)
        self.assertTrue(any(r['phase']=='OUTCOME_UNKNOWN' for r in self.fx.store.load()['requests'].values()))

    def test_scoping_does_not_clear_uncertain_or_stale_peer_exposure(self):
        if os.environ.get('XRP_SOL_EXPECT_BASELINE')=='1':return
        self.open_xrp();state=self.fx.store.load();lane=_lane(self.account,'XRP')
        self.assertTrue(self.safety._peers_protected(state,account=self.account,symbol='SOL'))
        self.assertFalse(self.safety._peers_protected(state,account=self.account,symbol='XRP'))
        missing=deepcopy(state);missing['snapshots'].pop(lane)
        self.assertFalse(self.safety._peers_protected(missing,account=self.account,symbol='SOL'))
        unknown=deepcopy(state);unknown['blocked_lanes'][lane]='MARKET_OWNERSHIP_RECONCILIATION_REQUIRED'
        self.assertFalse(self.safety._peers_protected(unknown,account=self.account,symbol='SOL'))
        stale=deepcopy(state);stale['snapshots'][lane]['at_ms']-=15001
        self.assertFalse(self.safety._peers_protected(stale,account=self.account,symbol='SOL'))

    def test_late_feed_change_keeps_certified_unsent_transient_reason(self):
        self.real_safety()
        msg=self.signal('xrp_liquidity_inverse');self.fx.seed(msg);self.tick()
        oid=self.fx.oracle.oid('ENTRY');order=self.fx.oracle.orders[oid]['view']['wire_order']
        self.fx.oracle.fill(oid,order['s'],order['p'])
        verify=self.safety.verify_exit_observation
        def late(**kwargs):
            generation=self.feed.health()['short_account']['generation']
            self.feed._receive(self.account,generation,json.dumps(dict(channel='orderUpdates',
                data=[dict(order=dict(coin='XRP',oid=1),status='filled',statusTimestamp=self.fx.oracle.now())])))
            return verify(**kwargs)
        with patch.object(self.safety,'verify_exit_observation',side_effect=late):self.tick(1000)
        request=next(r for r in self.fx.store.load()['requests'].values() if r['proposal']['leg']=='STOP')
        self.assertEqual(request['phase'],'ABORTED_UNSENT')
        expected=('FINAL_TRUSTED_CONTEXT_UNAVAILABLE' if os.environ.get('XRP_SOL_EXPECT_BASELINE')=='1'
                  else 'ACCOUNT_ACTIVITY_CHANGED_REOBSERVE_BEFORE_EXIT')
        self.assertEqual(request['unsent_reason'],expected)
        self.assertEqual(len(self.fx.http),1)

    def test_both_xrp_formulas_remain_locally_blocked(self):
        self.open_xrp()
        for family in ('r2732','xrp_liquidity_inverse'):
            if family=='r2732': self.fx.oracle.t=(self.fx.oracle.now()//900000+1)*900000+60000
            msg = (formula_alert(family,approved_ms=self.fx.oracle.now()) if family=='r2732'
                   else self.signal(family,cycle='new-'+family))
            self.fx.seed(msg); self.tick(1000)
            state = self.fx.store.load()
            self.assertFalse(any(r['proposal']['card_id']==msg['occurrence_id'] for r in state['requests'].values()))
            decision = state['entry_decisions'][msg['occurrence_id']]
            self.assertEqual(decision['reason'],'ENTRY_DEFERRED_FOR_OWNED_PROTECTION_AND_RECONCILIATION')
            if os.environ.get('XRP_SOL_EXPECT_BASELINE')!='1':
                self.assertEqual(decision['scope'],'market',decision)
        self.assert_xrp_waiting()

    def restart(self):
        self.supervisor.stop()
        fixture.RecoveryIsolationPostgresTests.restart(self)
        self.real_safety()

    def test_account_event_reobserves_then_protects_after_restart_and_lost_reply(self):
        self.open_xrp(pause=False)
        self.restart()
        self.fx.fail_reply=True  # accepted at venue, response lost
        self.tick(1000)
        if os.environ.get('XRP_SOL_EXPECT_BASELINE')=='1':
            self.assertEqual(self.fx.store.load()['position_recovery'][self.xrp]['phase'],'WAITING')
            self.assertEqual(len(self.fx.http),1)
            return
        self.assertEqual(len(self.fx.http),2)
        self.restart()
        for _ in range(4): self.tick(1000)
        state=self.fx.store.load()
        self.assertEqual([r['proposal']['leg'] for r in self.fx.oracle.requests],['ENTRY','STOP','TAKE_PROFIT'])
        self.assertEqual(state['position_recovery'][self.xrp]['phase'],'RESOLVED')
        self.assertTrue(all(r['phase'] in ('OBSERVED','ABORTED_UNSENT') for r in state['requests'].values()))

    def test_missing_account_inventory_refuses_sol_without_erasing_xrp(self):
        self.open_xrp()
        msg=self.signal('sol_sff1361');self.fx.seed(msg)
        self.read_failures['clearinghouseState']=1
        self.tick(1000)
        state=self.fx.store.load();decision=state['entry_decisions'][msg['occurrence_id']]
        self.assertEqual(decision['scope'],'account',decision)
        self.assertEqual(decision['reason'],'PUBLIC_READ_UNAVAILABLE')
        self.assertEqual(len(self.fx.http),1)
        self.assert_xrp_waiting()

    def test_budget_pressure_preserves_signal_deadline_and_no_late_or_duplicate_send(self):
        self.open_xrp()
        msg=self.signal('sol_sff1361');self.fx.seed(msg)
        tickets=[self.fx.budget.acquire('/info',dict(type='userFillsByTime'),priority='protection') for _ in range(5)]
        for ticket in tickets:ticket.check()
        self.tick(1000)
        state=self.fx.store.load();decision=state['entry_decisions'][msg['occurrence_id']]
        self.assertEqual(decision['reason'],'TESTNET_REQUEST_BUDGET_EXHAUSTED',decision)
        for ticket in tickets:ticket.finish([])
        self.restart();self.tick(91000)
        self.fx.ingest(msg);self.tick(1000)
        self.assertFalse(any(r['proposal']['symbol']=='SOL' for r in self.fx.oracle.requests))
        self.fx.store.compact_history(now_ms=self.fx.oracle.now(),force=True)
        archived=self.fx.store.archive_record(msg['occurrence_id'])
        self.assertEqual(archived['source']['entry_result']['outcome'],'NEVER_SUBMITTED')
        self.assertEqual(archived['source']['entry_result']['reason'],'ENTRY_WINDOW_EXPIRED')
        self.assertEqual(archived['source']['entry_result']['deadline'],msg['expires_at'])
        self.assertEqual(sum(e['kind']=='ENTRY_FINISHED' for e in archived['events']),1)
        self.assert_xrp_waiting()

    def test_actionable_protection_precedes_independent_entry(self):
        self.open_xrp(pause=False)
        if os.environ.get('XRP_SOL_EXPECT_BASELINE')=='1':return
        msg=self.signal('sol_sff1361');self.fx.seed(msg)
        result=self.tick(1000)
        self.assertEqual(result.get('operation'),'CREATE_EXIT',result)
        self.assertEqual(self.fx.oracle.requests[-1]['proposal']['symbol'],'XRP')
        decision=self.fx.store.load()['entry_decisions'][msg['occurrence_id']]
        self.assertEqual(decision['scope'],'cycle',decision)
        for _ in range(4):self.tick(1000)
        sent=[(r['proposal']['symbol'],r['proposal']['leg']) for r in self.fx.oracle.requests]
        self.assertEqual(sent[:4],[('XRP','ENTRY'),('XRP','STOP'),('XRP','TAKE_PROFIT'),('SOL','ENTRY')])


if __name__ == '__main__':
    # Optional reproducible performance entry point; never imported by startup.
    # Database remains the existing explicitly loopback-only CI connection.
    if not fixture.CI:raise SystemExit('HL_JOURNAL_CI_URL is required; skips are not acceptance')
    os.sched_setaffinity(0,{min(os.sched_getaffinity(0))})
    resource.setrlimit(resource.RLIMIT_AS,(2*1024**3,2*1024**3))
    os.environ['XRP_SOL_REAL_LATENCY']='1'
    unittest.main(verbosity=2)
