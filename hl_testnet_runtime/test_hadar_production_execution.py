"""Production intake, wire transport and reconciliation against a simulated venue."""
from copy import deepcopy
from dataclasses import replace
from datetime import datetime, timezone
from decimal import Decimal
import json
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import approved_alert_contract as contract
from approved_alert_fixtures import formula_alert, maxpain_alert, selected_formula_alert
from experimental_execution_fixtures import r2732_message
from eth_account import Account
from hyperliquid.utils.signing import recover_agent_or_user_from_l1_action

from . import hadar_compounding as compounding
from . import hadar_release as release
from . import experimental_plan_intake as intake
from . import hadar_release_observation as observation
from . import hadar_signal_relay as relay
from .experimental_execution_runtime import _lane
from .experimental_account_simulation import ACTIVE_SHORTS, HADAR_SUPPORTED_LONGS
from .experimental_plan_store import encoded
from .experimental_price_evidence import ArchivedPriceEvidence
from .experimental_runtime_owner import OwnerError, ProcessLease
from .experimental_source_archive import ReadOnlySourceArchive
from .hadar_release_state import HadarTradingState
from .request_budget import Budget, TICKETS
from .test_hadar_release import ADDRESS, CI, DeliveryPostgresFixture, FENCE, KEY, RawVenue, SOURCE_TIME
from .test_hype_watch_execution import hype_alert

MOCK_KEY = 'ae' * 32


class MockHyperliquid(RawVenue):
    """Simulate the HTTP boundary, including an accepted write with no reply."""
    def __init__(self):
        super().__init__()
        self.agent = Account.from_key(MOCK_KEY).address.lower()
        self.book, self.fills, self.sent = {}, [], []
        self.first_oid = 100
        self.size_decimals = {}
        self.funding = []
        self.lose_reply = False
        self.reject_next = False
        self.repeat_fill_history = False
        self.before_read = None
        self.deltas = {}
        self.short_limits = None
        self.position_time = None

    def connection(self, host, timeout):
        assert host == 'api.hyperliquid.xyz' and timeout == 4
        response = {}

        def send(method, path, body, headers):
            assert method == 'POST' and headers['Content-Type'] == 'application/json'
            payload = json.loads(body)
            code, result = self.handle(path, payload)
            raw = json.dumps(result).encode()
            response['value'] = SimpleNamespace(status=code, read=lambda cap: raw[:cap],
                getheader=lambda name: '1' if name == 'Retry-After' else None)

        return SimpleNamespace(request=send, getresponse=lambda: response['value'], close=lambda: None)

    def handle(self, path, payload):
        if path == '/exchange':
            return 200, self.exchange(payload)
        assert path == '/info'
        kind, user = payload['type'], payload.get('user')
        if self.before_read:
            self.before_read(kind)
        if kind == self.rate_limit:
            return 429, {'status': 'temporarily limited'}
        if kind == 'orderStatus':
            assert user == ADDRESS
            lookup = payload['oid']
            match = next((row for row in self.book.values()
                          if lookup in (row['order']['oid'], row['order'].get('cloid'))), None)
            return 200, {'status': 'unknownOid'} if match is None else {'status': 'order', 'order': match}
        if kind == 'userFillsByTime':
            assert user == ADDRESS and payload.get('aggregateByTime') is False
            rows = [fill for fill in self.fills if payload['startTime'] <= fill['time'] <= payload['endTime']]
            return 200, rows + rows if self.repeat_fill_history else rows
        if kind == 'userFunding':
            assert user == ADDRESS
            return 200, [row for row in self.funding
                         if payload['startTime'] <= row['time'] <= payload['endTime']]
        if kind == 'frontendOpenOrders':
            assert user == ADDRESS
            return 200, [row['order'] for row in self.book.values() if row['status'] == 'open']
        if kind == 'clearinghouseState':
            positions = dict(self.positions)
            for fill in self.fills:
                qty = Decimal(fill['sz']) * (1 if fill['side'] == 'B' else -1)
                positions[fill['coin']] = str(Decimal(positions.get(fill['coin'], '0')) + qty)
            for coin, qty in self.deltas.items():
                positions[coin] = str(Decimal(positions.get(coin, '0')) + Decimal(qty))
            original = super().read(kind, user=user)
            original['assetPositions'] = [dict(position=dict(coin=coin, szi=qty)) for coin, qty in positions.items()]
            original['time'] = self.position_time if self.position_time is not None else self.now()
            return 200, original
        result = super().read(kind, user=user, coin=payload.get('coin'))
        if kind == 'metaAndAssetCtxs':
            for asset in result[0]['universe']:
                asset['szDecimals'] = self.size_decimals.get(asset['name'], asset['szDecimals'])
        if kind == 'activeAssetData' and self.short_limits is not None:
            result['maxTradeSzs'][1], result['availableToTrade'][1] = self.short_limits
        if kind == 'spotClearinghouseState' and self.short_limits is not None:
            result['balances'][0]['hold'] = '0'
        return 200, result

    def exchange(self, body):
        action = body['action']
        signer = recover_agent_or_user_from_l1_action(action, body['signature'], None,
            body['nonce'], body['expiresAfter'], True).lower()
        assert signer == self.agent and self.now() < body['expiresAfter']
        self.now_ms += 2
        self.sent.append(dict(action=deepcopy(action), at=self.now(), expires=body['expiresAfter']))
        kind = action['type']
        if self.reject_next:
            self.reject_next = False
            return dict(status='ok', response=dict(type='order', data=dict(statuses=[{'error': 'rejected'}])))
        if kind == 'cancel':
            self.close(action['cancels'][0]['o'])
            return dict(status='ok', response=dict(type='cancel', data=dict(statuses=['success'])))
        if kind == 'batchModify':
            self.close(action['modifies'][0]['oid'])
            wire = action['modifies'][0]['order']
        else:
            assert kind == 'order'
            wire = action['orders'][0]
        oid = self.first_oid + len(self.book)
        self.add_order(oid, wire)
        if self.lose_reply:
            self.lose_reply = False
            raise TimeoutError('MOCK_REPLY_LOST_AFTER_ACCEPTED')
        return dict(status='ok', response=dict(type='order',
                    data=dict(statuses=[dict(resting=dict(oid=oid))])))

    def add_order(self, oid, wire):
        trigger = wire['t'].get('trigger')
        typ = 'Limit' if trigger is None else 'Stop Market' if trigger['tpsl'] == 'sl' else 'Take Profit Limit'
        self.book[oid] = dict(status='open', statusTimestamp=self.now(),
            order=dict(oid=oid, cloid=wire.get('c'), coin=observation.SYMBOLS[wire['a']],
                side='B' if wire['b'] else 'A', limitPx=wire['p'], origSz=wire['s'], sz=wire['s'],
                triggerPx=trigger['triggerPx'] if trigger else '0', isTrigger=trigger is not None,
                reduceOnly=wire['r'], orderType=typ, timestamp=self.now(), isPositionTpsl=False))

    def close(self, oid):
        before = self.book[oid]
        assert before['order']['cloid'] is not None
        before.update(status='canceled', statusTimestamp=self.now())

    def fill(self, oid, quantity):
        self.now_ms += 2
        envelope = self.book[oid]
        row = envelope['order']
        remaining = Decimal(row['sz']) - Decimal(quantity)
        assert remaining >= 0
        row['sz'] = str(remaining)
        envelope.update(status='open' if remaining else 'filled', statusTimestamp=self.now())
        self.fills.append(dict(coin=row['coin'], oid=oid, tid=len(self.fills)+1, sz=quantity,
            px=row['limitPx'], side=row['side'], time=self.now(), fee='0.01', feeToken='USDC',
            closedPnl='0'))


class ReleaseConfigTests(unittest.TestCase):
    def test_exact_render_service_commit_and_separate_fence(self):
        env = {'HADAR_RELEASE_MODE': release.EXECUTION_MODE, release.ENTRY_ENV: 'false',
            'RENDER_SERVICE_ID': release.HADAR_SERVICE, 'RENDER_GIT_COMMIT': 'a' * 40,
            release.COMMIT_ENV: 'b' * 40, release.EXECUTION_FENCE_ENV: contract.iso_ms(FENCE),
            release.DB_ENV: 'postgresql://ci:ci@dpg-isolated-a/hl_hadar_sample',
            release.ADDRESS_ENV: ADDRESS}
        with self.assertRaisesRegex(release.IntakeError, 'EXACT_APPROVED_EXECUTION_COMMIT'):
            release.configuration(env)
        env[release.COMMIT_ENV] = env['RENDER_GIT_COMMIT']
        candidate = release.configuration(env)
        self.assertIs(type(candidate), HadarTradingState)
        self.assertEqual(candidate.not_before_ms, FENCE)
        self.assertNotEqual(candidate.schema, release.HadarReadinessState.schema)
        env['RENDER_SERVICE_ID'] = release.YOAV_SERVICE
        with self.assertRaises(release.IntakeError):
            release.configuration(env)


@unittest.skipUnless(CI, 'Requires disposable loopback PostgreSQL')
class ProductionPathTests(DeliveryPostgresFixture):
    def setUp(self):
        super().setUp()
        with self.journal._transaction() as conn:
            conn.execute(f'DROP SCHEMA IF EXISTS {HadarTradingState.schema} CASCADE')
        self.store = HadarTradingState.for_ci(self.journal, ADDRESS, FENCE)
        self.store.initialize_readiness()
        Budget(self.journal).initialize()
        with self.journal._transaction() as conn:
            conn.execute(f'DELETE FROM {TICKETS}')
        self.venue = MockHyperliquid()
        self.env = {release.SECRET_ENV: KEY, observation.KEY_ENV: MOCK_KEY, release.ENTRY_ENV: 'true'}
        self.owner = ProcessLease.for_ci(self.journal)
        self.assertTrue(self.owner.acquire())
        self.addCleanup(lambda: self.owner.release())
        fake = patch('http.client.HTTPSConnection', side_effect=self.venue.connection)
        fake.start()
        self.addCleanup(fake.stop)
        self.service = self.open_execution()
        self.http = relay.Relay(self.journal._connect, KEY, clock=self.venue.now, post=self.deliver)

    def open_execution(self):
        archive = ArchivedPriceEvidence(ReadOnlySourceArchive.for_ci(CI))
        return release._setup(self.env, store=self.store, owner=self.owner,
                              clock=self.venue.now, price_evidence=archive)

    def settle(self, cycles=4):
        return [self.service.tick() for _ in range(cycles)]

    def publish_next(self, family='sol_sff1361', cycle='initial'):
        msg = self.short(family, cycle)
        self.publish(msg)
        self.assertEqual(self.http.tick()['delivered'], 1)
        return msg

    def live_exits(self):
        return {row['order']['orderType']: row['order'] for row in self.venue.book.values()
                if row['status'] == 'open' and row['order']['reduceOnly']}

    def late_hype_signal(self, cycle):
        reference = SOURCE_TIME + 60_000
        signal = hype_alert(reference=reference, approved=reference + 50_128, cycle=cycle)
        self.venue.now_ms = reference + 52_260
        self.publish(signal)
        self.assertEqual(self.http.tick()['delivered'], 1)
        deadline = contract.moment_ms(signal['expires_at'])
        self.venue.now_ms = deadline - 4_448
        return signal, deadline

    def test_xrp_pause_preserves_existing_reducing_orders_and_independent_sol(self):
        from . import hadar_execution as execution
        signal = self.publish_next('xrp_liquidity_inverse', 'historical-open')
        # Only seed a pre-pause entry. All later cycles use the real pause.
        with patch.object(execution, '_hadar_entry_pause', return_value=False):
            self.assertEqual(self.service.tick()['operation'], 'ENTRY')
        self.venue.fill(100, '2')
        self.settle(3)
        self.assertEqual(len(self.live_exits()), 2)
        self.assertTrue(all(o['reduceOnly'] and o['sz']=='2' for o in self.live_exits().values()))
        with self.journal._transaction() as conn:
            conn.execute(f"UPDATE {TICKETS} SET admitted_at = admitted_at - interval '70 seconds'")
        for family in ('xrp_liquidity_inverse', 'r2732'):
            msg = (self.short(family, 'paused-new') if family != 'r2732' else
                   formula_alert('r2732', approved_ms=SOURCE_TIME+60_000))
            self.publish(msg)
            self.assertEqual(self.http.tick()['delivered'], 1)
            self.settle(2)
            state = self.store.load()
            self.assertNotIn(msg['occurrence_id'], state['trades'])
            self.assertEqual(state['entry_blocked'][msg['occurrence_id']], execution.HADAR_XRP_PAUSE_REASON)
        # A historical reducing fill resizes the other order under the pause.
        take_oid = self.live_exits()['Take Profit Limit']['oid']
        self.venue.fill(take_oid, '1')
        self.settle(5)
        self.assertEqual(len(self.live_exits()), 2)
        self.assertTrue(all(o['reduceOnly'] and o['sz']=='1' for o in self.live_exits().values()))
        self.assertEqual(sum(not a['action']['orders'][0]['r'] for a in self.venue.sent if a['action']['type']=='order'), 1)
        # A second coin stays eligible, using a new nonexpired source occurrence.
        with self.journal._transaction() as conn:
            conn.execute(f"UPDATE {TICKETS} SET admitted_at = admitted_at - interval '70 seconds'")
        sol = self.publish_next('sol_sff1361', 'sol-after-pause')
        self.settle(3)
        self.assertIn(sol['occurrence_id'], self.store.load()['trades'])

    def test_sol_candidate_lock_through_signed_modify_restart_and_partial_fill(self):
        # Alternative logic is injected ONLY in this test. No runtime activation.
        from . import hadar_execution as execution, price_precision
        signal = self.publish_next()
        self.assertEqual(self.service.tick()['operation'], 'ENTRY')
        self.venue.fill(100, '2')
        self.settle(3)
        cid = signal['occurrence_id']
        original = self.store.load()['trades'][cid]
        self.assertEqual(self.live_exits()['Stop Market']['limitPx'], original['prices']['stop'])
        baseline = execution.HadarExecutionRuntime._conditional

        def alternative(worker, trade, context, now):
            value = baseline(worker, trade, context, now)
            if trade['source']['family'] != 'sol_sff1361':
                return value
            filled = list(trade['entry_fills'].values())
            average = sum(Decimal(f['quantity'])*Decimal(f['price']) for f in filled)/sum(
                Decimal(f['quantity']) for f in filled)
            previous = Decimal(trade['desired_stop'])
            mark = Decimal(worker._mark(trade, context, now)['mark_price'])
            if mark <= average*Decimal('.9875'):
                level = Decimal(price_precision.round_price(str(average*Decimal('.9965')), trade['asset']['decimals']))
                return str(min(previous, level))
            return str(previous)

        with patch.object(execution.HadarExecutionRuntime, '_conditional', alternative):
            self.venue.mark = '98.75'
            self.settle(3)
            self.assertEqual(Decimal(self.live_exits()['Stop Market']['limitPx']), Decimal('99.65'))
            self.assertEqual(self.live_exits()['Take Profit Limit']['limitPx'], original['prices']['take_profit'])
            self.venue.mark = '99'
            self.service = self.open_execution()
            before=len(self.venue.sent)
            self.settle(2)
            self.assertEqual(len(self.venue.sent), before)
            self.venue.fill(self.live_exits()['Take Profit Limit']['oid'], '1')
            # The synthetic clock did not advance during the preceding test
            # cycles. Model natural budget replenishment, never raise its cap.
            self.venue.now_ms += 70_000
            with self.journal._transaction() as conn:
                conn.execute(f"UPDATE {TICKETS} SET admitted_at = admitted_at - interval '70 seconds'")
            results=self.settle(5)
            self.assertEqual(len(self.live_exits()), 2)
            self.assertTrue(all(o['reduceOnly'] and o['sz']=='1' for o in self.live_exits().values()), (self.live_exits(),results))
            self.assertEqual(Decimal(self.live_exits()['Stop Market']['limitPx']), Decimal('99.65'))
        self.assertEqual(self.store.load()['trades'][cid]['prices'], original['prices'])

    def _rehearse_li_cap(self, cap):
        # Supply alternative effective target transiently at the existing
        # lifecycle seam. The immutable source/initial prices are not edited.
        from . import hadar_execution as execution, price_precision
        signal = self.publish_next('xrp_liquidity_inverse', 'cap-rehearsal')
        with patch.object(execution, '_hadar_entry_pause', return_value=False):
            self.assertEqual(self.service.tick()['operation'], 'ENTRY')
        self.venue.fill(100, '2')
        cid = signal['occurrence_id']
        baseline = execution.HadarExecutionRuntime._maintain_candidate

        def alternative(worker, state, context, now):
            trade=state['trades'][cid]
            prices=trade['prices']
            filled=list(trade['entry_fills'].values())
            if not filled:
                return baseline(worker,state,context,now)
            average=sum(Decimal(f['quantity'])*Decimal(f['price']) for f in filled)/sum(
                Decimal(f['quantity']) for f in filled)
            target=max(Decimal(prices['take_profit']), average*(1-cap))
            trade['prices']={**prices,'take_profit':price_precision.round_price(str(target),trade['asset']['decimals'])}
            try:
                return baseline(worker,state,context,now)
            finally:
                trade['prices']=prices

        with patch.object(execution.HadarExecutionRuntime, '_maintain_candidate', alternative):
            self.settle(3)
            trade=self.store.load()['trades'][cid]
            original=deepcopy(trade['prices'])
            expected=Decimal(price_precision.round_price(str(max(Decimal(original['take_profit']),
                Decimal(original['entry'])*(1-cap))),trade['asset']['decimals']))
            self.assertEqual(Decimal(self.live_exits()['Take Profit Limit']['limitPx']),expected)
            self.assertEqual(self.live_exits()['Stop Market']['limitPx'], original['stop'])
            self.service=self.open_execution()
            self.venue.fill(self.live_exits()['Take Profit Limit']['oid'], '1')
            self.settle(5)
            self.assertEqual(len(self.live_exits()),2)
            self.assertTrue(all(o['reduceOnly'] and o['sz']=='1' for o in self.live_exits().values()))
            self.assertEqual(Decimal(self.live_exits()['Take Profit Limit']['limitPx']),expected)
            self.assertEqual(self.store.load()['trades'][cid]['prices'],original)

    def test_li_candidate_cap_0_8_through_signed_protection(self):
        self._rehearse_li_cap(Decimal('.008'))

    def test_li_candidate_cap_1_25_through_signed_protection(self):
        self._rehearse_li_cap(Decimal('.0125'))

    def test_partial_candidate_cannot_pass_current_exact_quantity_signature_gate(self):
        from . import hadar_execution as execution, hadar_dispatch as dispatch
        from . import filled_quantity_dispatch as wire
        signal = formula_alert('r2732', approved_ms=SOURCE_TIME + 60_000)
        self.venue.margin = '200'
        self.publish(signal)
        self.assertEqual(self.http.tick()['delivered'], 1)
        with patch.object(execution, '_hadar_entry_pause', return_value=False):
            self.assertEqual(self.service.tick()['operation'], 'ENTRY')
        self.venue.fill(100, '2')
        self.settle(3)
        state = self.store.load()
        cid = signal['occurrence_id']
        original = next(r for r in state['requests'].values()
                        if r['proposal']['card_id']==cid and r['proposal']['leg']=='TAKE_PROFIT')
        self.assertEqual(wire.requested_order(dispatch._action(state, original, ADDRESS, self.venue.now()))['s'], '2')
        candidate = deepcopy(original)
        candidate['proposal']['operation']='PARTIAL_TAKE'
        order = wire.requested_order(candidate['proposal']['action'])
        order['s']='1'
        order['t']={'limit':{'tif':'Ioc'}}
        with self.assertRaisesRegex(dispatch.HadarDispatchError,'HADAR_EXACT_OWNED_PROTECTION_QUANTITY_REQUIRED'):
            dispatch._action(state, candidate, ADDRESS, self.venue.now())
        self.assertEqual(len(self.live_exits()), 2)

    def test_hype_enters_once_after_slow_final_read_within_original_window(self):
        signal, deadline = self.late_hype_signal('slow-final-read')
        collect = self.service.worker.venue.collect

        def delayed_final_read(state):
            if any(r['phase'] == 'OUTCOME_UNKNOWN' for r in state['requests'].values()):
                self.venue.now_ms += 3_600
            return collect(state)

        with patch.object(self.service.worker.venue, 'collect', side_effect=delayed_final_read):
            result = self.service.tick()

        self.assertEqual(result.get('operation'), 'ENTRY', result)
        self.assertEqual(self.deliver_direct(signal)['status'], 'DUPLICATE')
        self.assertEqual(len(self.venue.sent), 1)
        sent = self.venue.sent[0]
        self.assertEqual(sent['at'], deadline - 846)
        self.assertEqual(sent['expires'], deadline)
        self.assertEqual(sent['action']['orders'][0]['t'], {'limit': {'tif': 'Ioc'}})

    def test_hype_recovers_signer_read_and_reconciles_lost_reply_with_partial_protection(self):
        reference = contract.moment_ms('2026-12-16T20:09:00+00:00')
        signal = hype_alert(reference=reference, approved=reference + 29_500, cycle='signer-incident')
        signal.update(entry='62.99', stop='64.2498', take_profit='61.7302')
        signal['proof']['reference_price'] = signal['entry']
        signal['occurrence_id'] = contract.occurrence_id(signal)
        contract.validate(signal)
        self.venue.mark = signal['entry']
        self.venue.now_ms = reference + 30_694
        self.publish(signal)
        self.assertEqual(self.http.tick()['delivered'], 1)
        self.store.discover_closed_trades()
        self.store.mutate(lambda state: state[compounding.LEDGER]['portfolios'][signal['rule_id']]
                          .update(balance_usd='110.31', revision=1))
        self.venue.now_ms = reference + 36_656
        reads = []

        def lose_first_role_read(kind):
            if kind == 'userRole':
                reads.append(self.venue.now())
                if len(reads) == 1:
                    self.venue.now_ms = reference + 41_153
                    raise TimeoutError('simulated signer role read timeout')

        self.venue.before_read = lose_first_role_read
        self.venue.lose_reply = True
        self.assertEqual(self.service.tick()['status'], 'OUTCOME_UNKNOWN_RECONCILIATION_REQUIRED')
        self.assertEqual(len(reads), 2)
        sent, = self.venue.sent
        order, = sent['action']['orders']
        self.assertEqual((order['s'], order['t']), ('4.37', {'limit': {'tif': 'Ioc'}}))
        self.assertLess(sent['at'], reference + 60_000)
        request, = self.store.load()['requests'].values()
        self.assertEqual(request['phase'], 'OUTCOME_UNKNOWN')
        self.assertEqual(self.venue.book[100]['order']['cloid'], order['c'])

        self.venue.before_read = None
        self.venue.fill(100, '2.12')
        self.venue.close(100)  # An IOC's unfilled remainder is canceled by the venue.
        self.service = self.open_execution()
        self.assertEqual(self.deliver_direct(signal)['status'], 'DUPLICATE')
        self.settle(4)
        self.assertEqual(self.store.load()['requests'][request['request_id']]['observed_oid'], '100')
        self.assertEqual({kind: row['sz'] for kind, row in self.live_exits().items()},
                         {'Stop Market': '2.12', 'Take Profit Limit': '2.12'})
        self.assertEqual(sum(order.get('r') is False for write in self.venue.sent
                             for order in write['action'].get('orders', ())), 1)

    def test_hype_full_fill_after_signer_http_503_gets_two_exact_protections(self):
        _, deadline = self.late_hype_signal('signer-upstream-unavailable')
        calls = []
        handle = self.venue.handle

        def temporary_unavailable(path, payload):
            if payload.get('type') == 'userRole' and not calls:
                calls.append(payload)
                return 503, {'error': 'simulated outage'}
            return handle(path, payload)

        with patch.object(self.venue, 'handle', side_effect=temporary_unavailable):
            self.assertEqual(self.service.tick()['operation'], 'ENTRY')
        sent, = self.venue.sent
        self.assertLess(sent['at'], deadline)
        quantity = sent['action']['orders'][0]['s']
        self.venue.fill(100, quantity)
        self.settle(4)
        self.assertEqual({kind: row['sz'] for kind, row in self.live_exits().items()},
                         {'Stop Market': quantity, 'Take Profit Limit': quantity})
        self.assertEqual(len(self.venue.sent), 3)

    def test_hype_signer_link_recovery_at_deadline_does_not_send(self):
        signal, deadline = self.late_hype_signal('signer-recovers-too-late')
        reads = []

        def recover_at_deadline(kind):
            if kind != 'userRole':
                return
            reads.append(self.venue.now())
            if len(reads) == 1:
                self.venue.now_ms = deadline - 100
                raise TimeoutError('simulated signer role read timeout')
            self.venue.now_ms = deadline

        self.venue.before_read = recover_at_deadline
        self.assertEqual(self.service.tick()['status'], 'CANCELED_BEFORE_TRANSPORT')
        request, = self.store.load()['requests'].values()
        self.assertEqual(request['unsent_reason'], 'HADAR_DURABLE_REQUEST_EXPIRED')
        self.assertEqual(request['proposal']['source_expires_at'], signal['expires_at'])
        self.assertNotIn('hadar_signature_claim', request)
        self.settle(2)
        self.assertEqual(len(reads), 2)
        self.assertFalse(self.venue.sent)

    def test_signer_role_rate_limit_preserves_backoff_before_any_send(self):
        self.late_hype_signal('signer-rate-limit')
        reads = []
        self.venue.before_read = lambda kind: reads.append(kind)
        self.venue.rate_limit = 'userRole'
        self.assertEqual(self.service.tick()['status'], 'CANCELED_BEFORE_TRANSPORT')
        request, = self.store.load()['requests'].values()
        self.assertEqual(request['unsent_reason'], 'HADAR_SIGNER_LINK_HTTP_429')
        self.assertGreater(self.service.worker.venue.observer.retry_at, self.venue.now())
        self.assertEqual(reads.count('userRole'), 1)
        self.assertFalse(self.venue.sent)

    def test_persistent_signer_link_transport_error_is_certified_unsent(self):
        self.late_hype_signal('signer-transport-unavailable')
        reads = []

        def unavailable(kind):
            if kind == 'userRole':
                reads.append(kind)
                raise TimeoutError('simulated signer network failure')

        self.venue.before_read = unavailable
        self.assertEqual(self.service.tick()['status'], 'CANCELED_BEFORE_TRANSPORT')
        request, = self.store.load()['requests'].values()
        self.assertTrue(request['certified_unsent'])
        self.assertEqual(request['unsent_reason'], 'HADAR_SIGNER_LINK_TRANSPORT_UNAVAILABLE')
        self.assertNotIn('hadar_signature_claim', request)
        self.assertEqual(len(reads), 2)
        self.assertFalse(self.venue.sent)

    def accept_xrp_incident_order(self):
        reference = contract.moment_ms('2026-12-16T20:08:00+00:00')
        signal = selected_formula_alert('xrp_liquidity_inverse', reference_ms=reference,
            approved_ms=reference + 18_776, cycle='xrp-pending-incident')
        signal.update(entry='0.734236212389897555250', stop='0.7419667376840129172488756162',
            take_profit='0.7234256641704311558859167439', original_target='0.72177')
        signal['policy']['cancel_before_fill_price'] = '0.72177'
        signal['proof'].update(reference_price='0.73187', source_target='0.74197')
        signal['occurrence_id'] = contract.occurrence_id(signal)
        contract.validate(signal)
        self.venue.mark = '0.73187'
        self.venue.first_oid = 636732820991
        self.venue.size_decimals['XRP'] = 0
        self.venue.short_limits = '10000', '100'
        self.venue.max_size = '10000'
        self.venue.now_ms = reference + 20_000
        self.publish(signal)
        self.assertEqual(self.http.tick()['delivered'], 1)
        self.venue.now_ms = reference + 29_000
        result = self.service.tick()
        self.assertEqual(result.get('operation'), 'ENTRY', (result, self.store.load().get('entry_blocked')))
        order, = self.venue.sent[0]['action']['orders']
        self.assertEqual((order['p'], order['s'], order['t']), ('0.73424', '646', {'limit': {'tif': 'Gtc'}}))
        self.venue.now_ms = contract.moment_ms(signal['expires_at']) + 1
        self.service.tick()
        self.assertEqual(len(self.venue.sent), 1)
        self.assertEqual(self.venue.book[self.venue.first_oid]['status'], 'open')
        return signal

    # Rehearse pre-pause admission to retain existing lifecycle regressions.
    # The test above exercises unpatched current pause and historical exits.
    @patch("hl_testnet_runtime.hadar_execution._hadar_entry_pause", return_value=False)
    def test_xrp_pending_order_cancels_when_original_price_condition_is_met(self, _rehearse_pre_pause):
        signal = self.accept_xrp_incident_order()
        self.venue.mark = signal['policy']['cancel_before_fill_price']
        self.assertEqual(self.service.tick()['operation'], 'CANCEL')
        self.assertEqual(self.venue.sent[-1]['action']['cancels'][0]['o'], self.venue.first_oid)
        self.settle(2)
        self.assertEqual(self.venue.book[self.venue.first_oid]['status'], 'canceled')
        self.assertEqual(len(self.venue.sent), 2)

    @patch("hl_testnet_runtime.hadar_execution._hadar_entry_pause", return_value=False)
    def test_xrp_pending_order_cancels_at_its_own_deadline(self, _rehearse_pre_pause):
        signal = self.accept_xrp_incident_order()
        self.venue.now_ms = contract.pending_entry_deadline(signal) - 1
        self.assertEqual(self.service.tick()['status'], 'OBSERVED_NO_ACTION')
        self.venue.now_ms += 1
        self.assertEqual(self.service.tick()['operation'], 'CANCEL')
        self.assertEqual(self.venue.sent[-1]['action']['cancels'][0]['o'], self.venue.first_oid)
        self.assertEqual(self.venue.book[self.venue.first_oid]['status'], 'canceled')

    def test_hype_does_not_send_when_original_window_closes_after_budget_admission(self):
        signal, deadline = self.late_hype_signal('expires-during-transport')
        acquire = self.service.worker.venue.budget.acquire

        def reach_source_deadline(path, body, **kwargs):
            permit = acquire(path, body, **kwargs)
            if path == '/exchange':
                self.venue.now_ms = deadline
            return permit

        with patch.object(self.service.worker.venue.budget, 'acquire', side_effect=reach_source_deadline):
            self.assertEqual(self.service.tick()['status'], 'CANCELED_BEFORE_TRANSPORT')
        state = self.store.load()
        request, = state['requests'].values()
        self.assertEqual(request['proposal']['source_expires_at'], signal['expires_at'])
        self.assertEqual(request['unsent_reason'], 'HADAR_ENTRY_AUTHORITY_NOT_CURRENT')
        self.assertTrue(request['certified_unsent'])
        self.assertFalse(self.venue.sent)

    def test_slow_protection_reads_keep_both_exits_working_while_entries_are_disabled(self):
        signal = self.publish_next()
        self.assertEqual(self.service.tick().get('operation'), 'ENTRY')
        self.venue.fill(100, '1')
        self.env[release.ENTRY_ENV] = 'false'
        self.advance_past_budget_window()
        check_lane = self.service.worker.venue._check_live_lane

        def delayed_protection_read(state, proposal):
            self.assertNotEqual(proposal['operation'], 'ENTRY')
            check_lane(state, proposal)
            self.venue.now_ms += 1_400

        with patch.object(self.service.worker.venue, '_check_live_lane', side_effect=delayed_protection_read):
            first, second, _ = self.settle(3)

        self.assertEqual(first.get('operation'), 'CREATE_EXIT', first)
        self.assertEqual(second.get('operation'), 'CREATE_EXIT', second)
        self.assertEqual(len(self.venue.sent), 3)
        exits = self.live_exits()
        self.assertEqual({name: row['sz'] for name, row in exits.items()},
                         {'Stop Market': '1', 'Take Profit Limit': '1'})
        trade = self.store.load()['trades'][signal['occurrence_id']]
        self.assertEqual(trade['executed_quantities']['entry_filled'], '1')
        self.assertEqual(trade['executed_quantities']['position_open'], '1')
        self.assertTrue(all(trade['orders'][str(row['oid'])]['status'] == 'OPEN' for row in exits.values()))

    def test_expired_exchange_budget_permit_is_definitely_unsent(self):
        self.publish_next()
        acquire = self.service.worker.venue.budget.acquire

        def expired_exchange_permit(path, body, **kwargs):
            permit = acquire(path, body, **kwargs)
            return replace(permit, _deadline_ns=0) if path == '/exchange' else permit

        with patch.object(self.service.worker.venue.budget, 'acquire', side_effect=expired_exchange_permit):
            self.assertEqual(self.service.tick()['status'], 'CANCELED_BEFORE_TRANSPORT')
        request, = self.store.load()['requests'].values()
        self.assertTrue(request['certified_unsent'])
        self.assertTrue(request.get('hadar_signature_claim'))
        self.assertFalse(self.venue.sent)

    def long_signal(self, symbol):
        rule = next(rule for _, rule, coin, _ in HADAR_SUPPORTED_LONGS if coin == symbol)
        terms = {'ETH': ('100', '94', '105', '106'),
                 'XRP': ('100', '91', '103', '103')}
        entry, stop, take, target = terms[symbol]
        msg = maxpain_alert(approved_ms=SOURCE_TIME + 60_000, entry=entry, stop=stop, take_profit=take)
        msg.update(symbol=symbol, rule_id=rule, original_target=target)
        msg['policy']['source_price'] = f'HYPERLIQUID_{symbol}_PERPETUAL_TRADE_1M'
        msg['proof'].update(episode_key=target, timeframe='24h')
        msg['occurrence_id'] = contract.occurrence_id(msg)
        return contract.validate(msg)

    def deliver_direct(self, msg):
        stamp = str(self.venue.now() // 1000)
        raw = encoded(msg).encode()
        return self.service.accept(raw, {'X-Plan-Timestamp': stamp,
            'X-Plan-Signature': intake.signature(KEY, stamp, raw)})

    def rehearse_long_roster(self):
        # This explicit roster exists only in the disposable database. The
        # shipped roster and collector relay continue to reject both longs.
        self.enterContext(patch.object(HadarTradingState, 'roster', ACTIVE_SHORTS | HADAR_SUPPORTED_LONGS))
        with self.journal._transaction() as conn:
            conn.execute(f'DROP SCHEMA {HadarTradingState.schema} CASCADE')
        self.store = HadarTradingState.for_ci(self.journal, ADDRESS, FENCE)
        self.store.initialize_readiness()
        self.service = self.open_execution()

    def advance_past_budget_window(self):
        # The exchange uses a simulated clock. Align the disposable request
        # ledger with one elapsed REST window without extending any signal.
        self.venue.now_ms += 70_000
        with self.journal._transaction() as conn:
            conn.execute(f"UPDATE {TICKETS} SET admitted_at=admitted_at-interval '70 seconds'")

    def test_exact_long_is_not_admitted_by_the_shipped_roster(self):
        for symbol in ('ETH', 'XRP'):
            with self.assertRaisesRegex(release.IntakeError, 'FORMULA_NOT_ROUTED_TO_HADAR'):
                self.deliver_direct(self.long_signal(symbol))
        self.assertFalse(self.store.load()['sources'])
        self.assertFalse(self.venue.sent)

    def test_long_and_short_same_account_with_partial_and_full_protection_while_halted(self):
        self.rehearse_long_roster()
        long = self.long_signal('ETH')
        self.assertEqual(self.deliver_direct(long)['status'], 'RECORDED')
        sol = self.publish_next()
        self.venue.lose_reply = True
        self.assertEqual(self.service.tick()['status'], 'OUTCOME_UNKNOWN_RECONCILIATION_REQUIRED')
        self.owner.release()
        self.owner = ProcessLease.for_ci(self.journal)
        self.assertTrue(self.owner.acquire())
        self.service = self.open_execution()
        self.assertEqual(self.deliver_direct(long)['status'], 'DUPLICATE')
        self.assertEqual(self.service.tick()['status'], 'OBSERVED_NO_ACTION')
        self.advance_past_budget_window()
        second = self.service.tick()
        self.assertEqual(second.get('operation'), 'ENTRY', (second, self.store.load().get('entry_blocked')))
        orders = {row['order']['coin']: row['order'] for row in self.venue.book.values()}
        self.assertEqual({symbol: row['side'] for symbol, row in orders.items()}, {'ETH': 'B', 'SOL': 'A'})
        while_halted = ('0.30', orders['SOL']['sz'])
        self.venue.fill(orders['ETH']['oid'], while_halted[0])
        self.venue.fill(orders['SOL']['oid'], while_halted[1])
        self.env[release.ENTRY_ENV] = 'false'
        self.advance_past_budget_window()

        def assert_coverage(symbol, qty, side):
            exits = [r['order'] for r in self.venue.book.values() if r['status'] == 'open'
                     and r['order']['coin'] == symbol and r['order']['reduceOnly']]
            self.assertEqual({x['orderType'] for x in exits}, {'Stop Market', 'Take Profit Limit'})
            self.assertTrue(all(x['side'] == side and Decimal(x['sz']) == Decimal(qty) for x in exits))

        self.settle(5)
        assert_coverage('ETH', while_halted[0], 'A')
        assert_coverage('SOL', while_halted[1], 'B')
        remainder = Decimal(orders['ETH']['origSz']) - Decimal(while_halted[0])
        self.venue.fill(orders['ETH']['oid'], str(remainder))
        self.settle(3)
        assert_coverage('ETH', orders['ETH']['origSz'], 'A')
        assert_coverage('SOL', while_halted[1], 'B')
        self.assertEqual(len([r for r in self.venue.book.values() if not r['order']['reduceOnly']]), 2)
        saved = self.store.load()
        for signal in (long, sol):
            trade = saved['trades'][signal['occurrence_id']]
            self.assertEqual(trade['account'], ADDRESS)
            self.assertEqual(Decimal(trade['simulation_risk']['planned_usd']), Decimal(5))
            entry = saved['requests'][trade['entry_request']]
            self.assertLess(entry['attempt_at_ms'], contract.moment_ms(signal['expires_at']))

    @patch("hl_testnet_runtime.hadar_execution._hadar_entry_pause", return_value=False)
    def test_opposite_xrp_signals_share_one_market_in_hadar(self, _rehearse_pre_pause):
        self.rehearse_long_roster()
        long = self.long_signal('XRP')
        self.assertEqual(self.deliver_direct(long)['status'], 'RECORDED')
        short = self.publish_next('xrp_liquidity_inverse', 'opposite')
        self.assertEqual(self.service.tick()['operation'], 'ENTRY')
        self.settle(2)
        state = self.store.load()
        self.assertEqual(set(state['trades']), {long['occurrence_id']})
        self.assertEqual(state['entry_blocked'][short['occurrence_id']],
                         'SHARED_MARKET_INDEPENDENT_EXITS_NOT_ISOLATED')
        self.assertEqual(len(self.venue.sent), 1)

    def test_lost_reply_duplicate_restart_and_two_partial_fills_resize_both_exits(self):
        signal = self.publish_next()
        cid = signal['occurrence_id']
        self.venue.lose_reply = True
        self.assertEqual(self.service.tick()['status'], 'OUTCOME_UNKNOWN_RECONCILIATION_REQUIRED')
        self.assertEqual(len(self.venue.sent), 1)
        with self.journal._transaction() as conn:
            conn.execute('UPDATE hadar_alert_delivery.pending SET delivered_at=NULL WHERE occurrence_id=%s', (cid,))
        original = self.store.load()['trades'][cid]['entry_request']
        self.owner.release()
        self.owner = ProcessLease.for_ci(self.journal)
        self.assertTrue(self.owner.acquire())
        self.store = HadarTradingState.for_ci(self.journal, ADDRESS, FENCE)
        self.service = self.open_execution()
        self.assertEqual(self.http.tick()['delivered'], 1)
        self.assertEqual(sum(event.get('kind') == 'SOURCE_ALERT'
            for event in self.store.load()['events']), 1)
        self.venue.fill(100, '1')
        self.venue.repeat_fill_history = True
        results = self.settle(3)
        self.assertEqual({row['sz'] for row in self.live_exits().values()}, {'1'})
        self.assertEqual(len(self.live_exits()), 2, ([r.get('status') for r in results],
            Budget(self.journal).capacity()['used_weight'], self.store.load()['events'][-4:]))
        self.venue.fill(100, '1')
        self.env[release.ENTRY_ENV] = 'false'
        other = self.publish_next('xrp_liquidity_inverse', 'entry-halt')
        self.settle(3)
        self.assertEqual({row['sz'] for row in self.live_exits().values()}, {'2'})
        self.assertEqual(len(self.live_exits()), 2)
        saved = self.store.load()
        self.assertNotIn(other['occurrence_id'], saved['trades'])
        trade = saved['trades'][cid]
        self.assertEqual(saved['requests'][original]['observed_oid'], '100')
        self.assertEqual({f['order_id'] for f in trade['entry_fills'].values()}, {'100'})
        self.assertEqual(set(trade['entry_fills']), {'hl:1', 'hl:2'})
        self.assertEqual(trade['executed_quantities'], {'order_quantity': trade['quantity'],
            'entry_filled': '2', 'position_open': '2', 'account_position_reconciled': True})
        self.assertGreater(Decimal(trade['quantity']), Decimal('2'))
        self.assertEqual(len(self.venue.sent), 5)
        self.assertLess(self.venue.sent[0]['at'], contract.moment_ms(signal['expires_at']))
        for leg in ('STOP', 'TAKE_PROFIT'):
            oid = next(str(row['oid']) for row in self.live_exits().values()
                       if row['orderType'] == ('Stop Market' if leg == 'STOP' else 'Take Profit Limit'))
            self.assertEqual(trade['order_legs'][oid], leg)
            self.assertEqual(trade['orders'][oid]['status'], 'OPEN')
        print('HADAR_EXECUTION_WITNESS', json.dumps(dict(signal=cid, oid='100',
            cloid=trade['orders']['100']['cloid'], fills=sorted(trade['entry_fills']),
            protections={label: {'oid': row['oid'], 'quantity': row['sz']} for label,row in self.live_exits().items()})))

    @patch("hl_testnet_runtime.hadar_execution._hadar_entry_pause", return_value=False)
    def test_manual_coin_and_changed_position_are_quarantined(self, _rehearse_pre_pause):
        self.venue.add_order(98, dict(a=1, b=True, r=False, p='98', s='1', t={'limit': {'tif': 'Gtc'}}))
        sol = self.publish_next()
        xrp = self.publish_next('xrp_liquidity_inverse', 'independent')
        self.assertEqual(self.service.tick()['operation'], 'ENTRY')
        state = self.store.load()
        self.assertNotIn(sol['occurrence_id'], state['trades'])
        self.assertIn(xrp['occurrence_id'], state['trades'])
        self.assertEqual(state['simulation_market_blocks'][_lane(ADDRESS, 'SOL')],
                         'MANUAL_OR_UNATTRIBUTED_MARKET_ACTIVITY')
        oid = next(oid for oid in self.venue.book if oid != 98)
        self.venue.fill(oid, '1')
        self.venue.deltas['XRP'] = '.25'
        self.settle()
        self.assertEqual(len(self.venue.sent), 1)
        self.assertEqual(self.venue.book[98]['status'], 'open')
        self.assertEqual(self.store.load()['simulation_market_blocks'][_lane(ADDRESS, 'XRP')],
                         'MANUAL_OR_UNATTRIBUTED_MARKET_ACTIVITY')

    @patch("hl_testnet_runtime.hadar_execution._hadar_entry_pause", return_value=False)
    def test_manual_xrp_close_releases_new_signal_after_two_fresh_observations(self, _rehearse_pre_pause):
        signal = formula_alert('r2732', approved_ms=SOURCE_TIME + 60_000)
        terms = r2732_message(entry=.76734, decision_ms=SOURCE_TIME)
        signal.update({k: terms[k] for k in ('entry', 'stop', 'take_profit', 'policy')})
        signal['occurrence_id'] = contract.occurrence_id(signal)
        cid = signal['occurrence_id']
        lane = _lane(ADDRESS, 'XRP')
        self.venue.mark, self.venue.max_size = '.76767', '3500'
        self.venue.short_limits, self.venue.margin = ('3500', '200'), '200'
        self.publish(signal)
        self.assertEqual(self.http.tick()['delivered'], 1)
        result = self.service.tick()
        self.assertEqual(result.get('operation'), 'ENTRY', (result, self.store.load().get('entry_blocked')))
        entry = self.venue.book[100]
        for qty, px in (('564', '.76768'), ('303', '.76767'), ('435', '.76767')):
            self.venue.fill(100, qty)
            self.venue.fills[-1]['px'] = px
        self.venue.fills[-1]['fee'] = '.843343'
        self.venue.funding.append(dict(time=self.venue.now()+1, hash='0x'+'a'*64,
            delta=dict(type='funding', coin='XRP', szi='-1302', usdc='-.107875')))
        if entry['status'] == 'open':
            self.venue.close(100)
        self.settle(3)
        self.assertEqual(self.store.load()['snapshots'][lane]['position_quantity'], '-1302')
        self.assertEqual(len(self.live_exits()), 2)
        sent = len(self.venue.sent)
        self.venue.now_ms += 4_000
        for order in self.live_exits().values():
            envelope = self.venue.book[order['oid']]
            envelope.update(status='reduceOnlyCanceled', statusTimestamp=self.venue.now())
        for qty, px, pos in (('580', '.75706', '-1302'), ('91', '.75707', '-722'),
                             ('631', '.75707', '-631')):
            self.venue.fills.append(dict(coin='XRP', oid=635326283217, tid=len(self.venue.fills)+1,
                sz=qty, px=px, side='B', time=self.venue.now(), fee='.01', feeToken='USDC',
                dir='Close Short', startPosition=pos, closedPnl='13.812208' if qty == '631' else '0'))
        self.venue.position_time = self.venue.now() - 198
        self.venue.deltas['XRP'] = '-1302'
        self.venue.now_ms += 10
        self.service.tick()
        stale = self.store.load()
        self.assertEqual(stale['trades'][cid]['phase'], 'OPEN')
        self.assertIn(lane, stale['simulation_market_blocks'])
        self.venue.position_time = None
        del self.venue.deltas['XRP']
        self.service.tick()
        self.assertEqual(self.store.load()['trades'][cid]['phase'], 'OPEN')
        self.service.tick()  # The same timestamp is never a second observation.
        self.assertEqual(self.store.load()['trades'][cid]['phase'], 'OPEN')
        self.venue.now_ms += 1
        self.service = self.open_execution()
        self.service.tick()
        closed = self.store.load()
        self.assertEqual(closed['trades'][cid]['phase'], 'MANUALLY_CLOSED')
        self.assertNotIn(lane, closed['simulation_market_blocks'])
        self.assertEqual(len(self.venue.sent), sent)
        # The exchange test clock jumps a minute. Age PostgreSQL budget admissions
        # as well, since the budget uses the database clock.
        self.venue.now_ms += 70_000
        with self.journal._transaction() as conn:
            conn.execute(f"UPDATE {TICKETS} SET admitted_at = admitted_at - interval '70 seconds'")
        self.assertEqual(self.service.tick(), {})
        archived = self.store.archive_record(cid)['trade']
        self.assertEqual(archived['phase'], 'MANUALLY_CLOSED')
        self.assertEqual(Decimal(archived['settlement']['net_usd']), Decimal('12.810990'))
        from .hadar_compounding import risk_for
        self.assertEqual(Decimal(risk_for(self.store.load(), signal['rule_id'])['planned_usd']),
                         Decimal('5.6405495'))
        fills = [f for f in archived['manual_closure_snapshot']['fills'] if f['oid'] == '635326283217']
        self.assertEqual(sum(Decimal(f['quantity']) for f in fills), Decimal(1302))
        inverse = self.short('xrp_liquidity_inverse', 'independent-risk')
        self.assertEqual(Decimal(risk_for(self.store.load(), inverse['rule_id'])['planned_usd']), Decimal(5))
        next_decision = SOURCE_TIME + 900_000
        self.venue.now_ms = next_decision + 70_000
        fresh = formula_alert('r2732', approved_ms=next_decision + 60_000)
        terms = r2732_message(entry=.76734, decision_ms=next_decision)
        fresh.update({k: terms[k] for k in ('entry', 'stop', 'take_profit', 'policy')})
        fresh['occurrence_id'] = contract.occurrence_id(fresh)
        self.publish(fresh)
        self.assertEqual(self.http.tick()['delivered'], 1)
        result = self.service.tick()
        self.assertEqual(result.get('operation'), 'ENTRY', (result, self.store.load().get('entry_blocked')))
        self.assertEqual(len(self.venue.sent), sent+1)
        next_trade = self.store.load()['trades'][fresh['occurrence_id']]
        self.assertEqual(Decimal(next_trade['simulation_risk']['planned_usd']), Decimal('5.6405495'))
        placed_risk = Decimal(next_trade['quantity']) * abs(
            Decimal(next_trade['prices']['stop']) - Decimal(next_trade['prices']['entry']))
        self.assertGreater(placed_risk, Decimal(5))
        self.assertLessEqual(placed_risk, Decimal('5.6405495'))
        self.settle(2)
        self.assertEqual(len(self.venue.sent), sent+1)

    @patch("hl_testnet_runtime.hadar_execution._hadar_entry_pause", return_value=False)
    def test_partial_manual_close_stays_open_and_does_not_block_sol(self, _rehearse_pre_pause):
        signal = self.publish_next('xrp_liquidity_inverse', 'open-xrp')
        self.assertEqual(self.service.tick()['operation'], 'ENTRY')
        self.venue.fill(100, '2')
        self.settle(3)
        self.assertEqual(len(self.live_exits()), 2)
        self.venue.now_ms += 2
        self.venue.fills.append(dict(coin='XRP', oid=635326283217, tid=len(self.venue.fills)+1,
            sz='1', px='99', side='B', time=self.venue.now(), fee='.01', feeToken='USDC',
            dir='Close Short', startPosition='-2'))
        self.venue.now_ms += 70_000
        with self.journal._transaction() as conn:
            conn.execute(f"UPDATE {TICKETS} SET admitted_at = admitted_at - interval '70 seconds'")
        xrp = self.publish_next('xrp_liquidity_inverse', 'xrp-after-partial')
        sol = selected_formula_alert('sol_sff1361',
            reference_ms=SOURCE_TIME + 120_000, cycle='sol-during-partial')
        self.publish(sol)
        self.assertEqual(self.http.tick()['delivered'], 1)
        result = self.service.tick()
        self.assertEqual(result.get('operation'), 'ENTRY', (result, self.store.load().get('entry_blocked')))
        state = self.store.load()
        self.assertEqual(state['hadar_compounding']['portfolios'][signal['rule_id']]['balance_usd'], '100')
        self.assertEqual(state['trades'][signal['occurrence_id']]['phase'], 'OPEN')
        self.assertEqual(state['entry_blocked'][xrp['occurrence_id']],
                         'HADAR_MANUAL_CLOSE_POSITION_NOT_FLAT')
        self.assertNotIn(xrp['occurrence_id'], state['trades'])
        self.assertIn(sol['occurrence_id'], state['trades'])
        self.assertIsNone(self.store.archive_record(signal['occurrence_id']))
        self.assertEqual(len(self.live_exits()), 2)

    def test_backfills_archived_loss_once_then_sizes_next_sol_entry(self):
        old = self.short('sol_sff1361', 'before-compounding')
        cid = old['occurrence_id']
        older = self.venue.now() - 50_000
        with self.store._history_transaction() as (db, _, save):
            db.insert(dict(occurrence_id=cid, source={}, snapshots={}, trade=dict(
                cid=cid, source=old, phase='CLOSED', account=ADDRESS, symbol='SOL', side='SHORT', orders={},
                entry_fills={'hl:1': dict(order_id='200', at_ms=older, quantity='1', price='100')},
                exit_fills={'hl:2': dict(order_id='201', at_ms=older+50, quantity='1', price='101')})))
            save()
        common = dict(coin='SOL', sz='1', fee='0.01', feeToken='USDC')
        self.venue.fills.extend([
            dict(common, oid=200, tid=1, side='A', px='100', time=older, closedPnl='0'),
            dict(common, oid=201, tid=2, side='B', px='101', time=older+50, closedPnl='-1')])
        self.assertEqual(self.service.tick(), {})
        self.assertEqual(self.service.tick(), {})
        self.service = self.open_execution()
        self.assertEqual(self.service.tick(), {})
        ledger = self.store.load()['hadar_compounding']
        self.assertEqual(ledger['portfolios'][old['rule_id']], dict(balance_usd='98.98', revision=1))
        self.assertEqual(Decimal(ledger['backfill_receipts'][cid]['net_usd']), Decimal('-1.02'))
        fresh = self.publish_next('sol_sff1361', 'after-compounding')
        result = self.service.tick()
        self.assertEqual(result.get('operation'), 'ENTRY', result)
        trade = self.store.load()['trades'][fresh['occurrence_id']]
        self.assertEqual(Decimal(trade['simulation_risk']['planned_usd']), Decimal('4.949'))
        self.assertEqual(len(self.venue.sent), 1)

    def test_rate_limit_and_stale_data_cannot_refresh_the_entry_window(self):
        signal = self.publish_next()
        self.venue.rate_limit = 'frontendOpenOrders'
        self.assertEqual(self.service.tick()['status'], 'WAITING_FOR_HYPERLIQUID_RATE_LIMIT')
        self.venue.rate_limit = None
        self.venue.now_ms = contract.moment_ms(signal['expires_at']) - 1000
        self.venue.before_read = lambda kind: setattr(self.venue, 'now_ms', self.venue.now_ms+16000)
        self.service.tick()
        self.venue.before_read = None
        self.service.tick()
        self.assertFalse(self.venue.sent)
        cid = signal['occurrence_id']
        source = self.store.load()['sources'].get(cid)
        if source is None:
            source = self.store.archive_record(cid)['source']
        self.assertEqual(source['entry_result']['reason'], 'ENTRY_WINDOW_EXPIRED')

    def test_second_owner_and_wrong_account_cannot_dispatch(self):
        signal = self.publish_next()
        contender = ProcessLease.for_ci(self.journal)
        self.addCleanup(contender.release)
        with self.assertRaises(OwnerError):
            contender.acquire()
        self.venue.link = '0x' + '42' * 20
        self.assertEqual(self.service.tick()['status'], 'CANCELED_BEFORE_TRANSPORT')
        state = self.store.load()
        self.assertEqual(state['entry_blocked'][signal['occurrence_id']], 'API_WALLET_ACCOUNT_MISMATCH')
        self.assertEqual(self.venue.attempts.count('userRole'), 1)
        self.assertFalse(self.venue.sent)

    def test_rejected_stop_uses_public_no_order_proof_before_recovery(self):
        signal = self.publish_next()
        self.assertEqual(self.service.tick()['operation'], 'ENTRY')
        self.venue.fill(100, '2')
        self.venue.reject_next = True
        self.assertEqual(self.service.tick()['operation'], 'CREATE_EXIT')
        self.assertFalse(self.live_exits())
        self.settle(3)
        self.assertEqual({k:row['sz'] for k,row in self.live_exits().items()},
                         {'Stop Market': '2', 'Take Profit Limit': '2'})
        state = self.store.load()
        rejected = [r for r in state['requests'].values() if r.get('terminal_state') == 'REJECTED_NO_ORDER']
        self.assertEqual(len(rejected), 1)
        self.assertEqual(rejected[0]['proposal']['card_id'], signal['occurrence_id'])
        self.assertEqual(len(self.venue.sent), 4)

    @patch("hl_testnet_runtime.hadar_execution._hadar_entry_pause", return_value=False)
    def test_simultaneous_xrp_uses_existing_priority_and_one_entry(self, _rehearse_pre_pause):
        first = formula_alert('r2732', approved_ms=SOURCE_TIME + 60_000)
        self.publish(first)
        self.assertEqual(self.http.tick()['delivered'], 1)
        second = self.publish_next('xrp_liquidity_inverse', 'two')
        winner = min((first, second), key=lambda msg: (msg['source_at'], msg['occurrence_id']))
        self.settle(2)
        state = self.store.load()
        self.assertEqual(set(state['trades']), {winner['occurrence_id']})
        self.assertEqual(len(self.venue.sent), 1)
        trade = state['trades'][winner['occurrence_id']]
        price_risk = Decimal(trade['quantity'])*abs(
            Decimal(trade['prices']['stop']) - Decimal(trade['prices']['entry']))
        self.assertLessEqual(price_risk, Decimal(5))
        self.assertEqual(Decimal(trade['quantity']) % Decimal('.01'), 0)
        self.assertEqual(trade['simulation_risk']['balance_usd'], '100')

    def test_account_collateral_blocks_before_reserving_an_order(self):
        signal = self.publish_next()
        self.venue.margin = '.01'
        self.service.tick()
        state = self.store.load()
        self.assertEqual(state['entry_blocked'][signal['occurrence_id']], 'INSUFFICIENT_AVAILABLE_COLLATERAL')
        self.assertFalse(state['requests'])
        self.assertFalse(self.venue.sent)

    @patch("hl_testnet_runtime.hadar_execution._hadar_entry_pause", return_value=False)
    def test_reconciliation_commits_before_independent_new_entry_reads(self, _rehearse_pre_pause):
        signal = self.publish_next()
        self.venue.lose_reply = True
        self.assertEqual(self.service.tick()['status'], 'OUTCOME_UNKNOWN_RECONCILIATION_REQUIRED')
        peer = self.publish_next('xrp_liquidity_inverse', 'peer-after-timeout')
        self.assertEqual(self.service.tick()['status'], 'OBSERVED_NO_ACTION')
        state = self.store.load()
        own = state['requests'][state['trades'][signal['occurrence_id']]['entry_request']]
        self.assertEqual(own['observed_oid'], '100')
        self.assertNotIn(peer['occurrence_id'], state['trades'])
        result = self.service.tick()
        self.assertEqual(result.get('operation'), 'ENTRY', (result, Budget(self.journal).capacity()))
        self.assertEqual(len(self.venue.sent), 2)

    @patch("hl_testnet_runtime.hadar_execution._hadar_entry_pause", return_value=False)
    def test_r2732_profit_lock_uses_closed_producer_candle(self, _rehearse_pre_pause):
        signal = formula_alert('r2732', approved_ms=SOURCE_TIME + 60_000)
        self.venue.margin = '200'
        self.publish(signal)
        self.assertEqual(self.http.tick()['delivered'], 1)
        result = self.service.tick()
        self.assertEqual(result.get('operation'), 'ENTRY', (result, self.store.load().get('entry_blocked')))
        self.venue.fill(100, '2')
        self.settle(3)
        trade = self.store.load()['trades'][signal['occurrence_id']]
        self.assertEqual(self.live_exits()['Stop Market']['limitPx'], trade['prices']['stop'])
        opened = contract.moment_ms(signal['source_at'])
        def time(ms):
            return datetime.fromtimestamp(ms / 1000, timezone.utc)
        def insert_bar(start, *, opening, high, low, close):
            with self.journal._connect(autocommit=True) as conn:
                conn.execute('''INSERT INTO public.research_price_archive_bars
                    (route,symbol,open_time_utc,close_time_utc,open,high,low,close,volume,created_at_utc)
                    VALUES ('HYPERLIQUID_PERP_TRADE_1M','XRP',%s,%s,%s,%s,%s,%s,NULL,%s)''',
                    (time(start), time(start+59_999), opening, high, low, close, time(start+60_000)))
        migration = Path(__file__).resolve().parents[1] / 'migrations' / '044_continuous_price_archive.sql'
        with self.journal._connect(autocommit=True) as conn:
            conn.execute('DROP TABLE IF EXISTS public.research_price_archive_bars CASCADE')
            conn.execute(migration.read_text())
            # The production archive has the later Hyperliquid route expansion.
            conn.execute('''ALTER TABLE public.research_price_archive_bars
                DROP CONSTRAINT IF EXISTS research_price_archive_bars_route_check,
                DROP CONSTRAINT IF EXISTS research_price_archive_bars_check''')
        insert_bar(opened+60_000, opening=98.8, high=98.9, low=98.7, close=98.8)
        original_stop = self.live_exits()['Stop Market']
        before = len(self.venue.sent)
        self.venue.now_ms = opened + 121_000
        self.venue.mark = '98.8'
        self.assertEqual(self.service.tick()['status'], 'OBSERVED_NO_ACTION')
        self.assertEqual(self.store.load()['trades'][signal['occurrence_id']]['source_archive_wait_reason'],
                         'SOURCE_REFERENCE_WINDOW_GAP')
        self.assertEqual(self.live_exits()['Stop Market'], original_stop)

        insert_bar(opened, opening=100, high=100, low=98.5, close=98.8)
        self.venue.now_ms = opened + 155_000
        self.assertEqual(self.service.tick()['status'], 'OBSERVED_NO_ACTION')
        self.assertEqual(self.store.load()['trades'][signal['occurrence_id']]['source_archive_wait_reason'],
                         'SOURCE_CLOSED_RANGE_STALE')
        self.assertEqual(self.live_exits()['Stop Market'], original_stop)
        self.assertEqual(len(self.venue.sent), before)

        insert_bar(opened+120_000, opening=98.8, high=98.9, low=98.7, close=98.8)
        self.venue.now_ms = opened + 181_000
        self.assertEqual(self.service.tick()['operation'], 'AMEND_EXIT')
        self.assertNotIn('source_archive_wait_reason', self.store.load()['trades'][signal['occurrence_id']])
        self.assertEqual(Decimal(self.live_exits()['Stop Market']['limitPx']),
                         Decimal(signal['policy']['locked_stop']))
        self.assertEqual(self.live_exits()['Stop Market']['sz'], '2')
