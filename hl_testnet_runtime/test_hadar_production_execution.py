"""Production intake, wire transport and reconciliation against a simulated venue."""
from copy import deepcopy
from datetime import datetime, timezone
from decimal import Decimal
import json
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import approved_alert_contract as contract
from approved_alert_fixtures import formula_alert
from eth_account import Account
from hyperliquid.utils.signing import recover_agent_or_user_from_l1_action

from . import hadar_release as release
from . import hadar_dispatch
from . import hadar_release_observation as observation
from . import hadar_signal_relay as relay
from .experimental_execution_runtime import _lane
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
        self.asset_reads = []
        self.lose_reply = False
        self.reject_next = False
        self.repeat_fill_history = False
        self.before_read = None
        self.deltas = {}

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
        if kind == 'activeAssetData':
            self.asset_reads.append(payload['coin'])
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
            return 200, original
        return 200, super().read(kind, user=user, coin=payload.get('coin'))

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
        oid = len(self.book) + 100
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
            px=row['limitPx'], side=row['side'], time=self.now(), fee='0.01', feeToken='USDC'))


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
        other = self.publish_next(cycle='entry-halt')
        asset_reads_before_halt = len(self.venue.asset_reads)
        self.settle(3)
        self.assertEqual({row['sz'] for row in self.live_exits().values()}, {'2'})
        self.assertEqual(len(self.live_exits()), 2)
        saved = self.store.load()
        self.assertNotIn(other['occurrence_id'], saved['trades'])
        self.assertEqual(len(self.venue.asset_reads), asset_reads_before_halt)
        trade = saved['trades'][cid]
        self.assertEqual(saved['requests'][original]['observed_oid'], '100')
        self.assertEqual({f['order_id'] for f in trade['entry_fills'].values()}, {'100'})
        self.assertEqual(set(trade['entry_fills']), {'hl:1', 'hl:2'})
        self.assertEqual(trade['executed_quantities'], {'order_quantity': trade['quantity'],
            'entry_filled': '2', 'position_open': '2', 'account_position_reconciled': True})
        self.assertGreater(Decimal(trade['quantity']), Decimal('2'))
        self.assertEqual(len(self.venue.sent), 5)
        entries = [record for record in self.venue.sent if record['action']['type'] == 'order'
                   and not record['action']['orders'][0]['r']]
        self.assertEqual(len(entries), 1)
        self.assertLessEqual(contract.moment_ms(signal['approved_at']), entries[0]['at'])
        self.assertLess(entries[0]['at'], contract.moment_ms(signal['expires_at']))
        self.assertEqual(trade['simulation_risk']['balance_usd'], '100')
        price_risk = Decimal(trade['quantity'])*abs(
            Decimal(trade['prices']['stop']) - Decimal(trade['prices']['entry']))
        self.assertLessEqual(price_risk, Decimal(5))
        for leg in ('STOP', 'TAKE_PROFIT'):
            oid = next(str(row['oid']) for row in self.live_exits().values()
                       if row['orderType'] == ('Stop Market' if leg == 'STOP' else 'Take Profit Limit'))
            self.assertEqual(trade['order_legs'][oid], leg)
            self.assertEqual(trade['orders'][oid]['status'], 'OPEN')
        print('HADAR_EXECUTION_WITNESS', json.dumps(dict(signal=cid, oid='100',
            cloid=trade['orders']['100']['cloid'], fills=sorted(trade['entry_fills']),
            protections={label: {'oid': row['oid'], 'quantity': row['sz']} for label,row in self.live_exits().items()})))

    def test_manual_coin_and_changed_position_are_quarantined(self):
        self.venue.add_order(98, dict(a=1, b=True, r=False, p='98', s='1', t={'limit': {'tif': 'Gtc'}}))
        sol = self.publish_next()
        self.assertEqual(self.service.tick()['status'], 'OBSERVED_NO_ACTION')
        state = self.store.load()
        self.assertNotIn(sol['occurrence_id'], state['trades'])
        self.assertFalse(state['requests'])
        self.assertFalse(self.venue.sent)
        self.assertEqual(state['simulation_market_blocks'][_lane(ADDRESS, 'SOL')],
                         'MANUAL_OR_UNATTRIBUTED_MARKET_ACTIVITY')
        self.assertEqual(self.venue.book[98]['status'], 'open')
        self.venue.book[98]['status'] = 'canceled'  # External owner removes the order.
        self.venue.deltas['SOL'] = '-.25'
        self.assertEqual(self.service.tick()['status'], 'OBSERVED_NO_ACTION')
        self.assertFalse(self.venue.sent)
        self.venue.deltas.clear()
        self.assertEqual(self.service.tick()['operation'], 'ENTRY')
        oid = next(oid for oid in self.venue.book if oid != 98)
        self.venue.fill(oid, '1')
        self.venue.deltas['SOL'] = '.25'
        self.settle()
        self.assertEqual(len(self.venue.sent), 1)
        self.assertEqual(self.venue.book[98]['status'], 'canceled')
        self.assertEqual(self.store.load()['simulation_market_blocks'][_lane(ADDRESS, 'SOL')],
                         'MANUAL_OR_UNATTRIBUTED_MARKET_ACTIVITY')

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

    def test_simultaneous_watch_signals_never_use_sol_admission_or_capacity(self):
        xrp = self.publish_next('xrp_liquidity_inverse', 'simultaneous')
        hype = hype_alert(reference=SOURCE_TIME + 60_000)
        self.publish(hype)
        self.assertEqual(self.http.tick()['delivered'], 1)
        sol = self.publish_next()
        with patch.object(hadar_dispatch, 'sign_l1_action', wraps=hadar_dispatch.sign_l1_action) as signer:
            self.assertEqual(self.service.tick()['operation'], 'ENTRY')
            self.assertEqual(signer.call_count, 1)
        state = self.store.load()
        self.assertEqual(set(state['trades']), {sol['occurrence_id']})
        self.assertEqual({r['proposal']['card_id'] for r in state['requests'].values()}, {sol['occurrence_id']})
        for msg in (xrp, hype):
            self.assertEqual(state['readiness_decisions'][msg['occurrence_id']]['decision'],
                             'OBSERVATION_DEFERRED_FOR_SOL')
        self.assertEqual(set(self.venue.asset_reads), {'SOL'})
        self.assertEqual(len(self.venue.sent), 1)

    def test_idle_watches_record_decisions_and_r2732_stays_paused(self):
        xrp = self.publish_next('xrp_liquidity_inverse', 'watch')
        hype = hype_alert(reference=SOURCE_TIME + 60_000)
        r2732 = formula_alert('r2732', approved_ms=SOURCE_TIME + 60_000)
        for msg in (hype, r2732):
            self.publish(msg)
        self.assertEqual(self.http.tick()['delivered'], 2)
        state = self.store.load()
        cid = r2732['occurrence_id']
        self.assertEqual(state['readiness_decisions'][cid]['decision'], 'HADAR_PILOT_ENTRY_PAUSED')
        self.assertEqual(state['sources'][cid]['entry_permission'], 'RETIRED')
        with patch.object(hadar_dispatch, 'sign_l1_action', side_effect=AssertionError('WATCH_MUST_NOT_SIGN')) as signer:
            decisions = self.service.tick()
            for msg in (xrp, hype):
                decision = decisions[msg['occurrence_id']]
                self.assertEqual(decision['decision'], 'WOULD_ENTER')
                self.assertFalse(decision['execution_enabled'])
            self.assertEqual(self.service.tick(), {})
            signer.assert_not_called()
        state = self.store.load()
        self.assertFalse(state['trades'])
        self.assertFalse(state['requests'])
        self.assertFalse(self.venue.sent)
        self.assertEqual(self.store.archive_record(cid)['source']['source'], r2732)

    def test_last_signing_boundary_rejects_a_prepared_non_pilot_entry(self):
        # Simulate a durable proposal from the four-formula predecessor.
        signal = self.publish_next('xrp_liquidity_inverse', 'previous-release')
        runtime = self.service.worker
        with patch.object(hadar_dispatch, 'pilot_entry_allowed', return_value=True):
            context = runtime._collect(self.store.load())
            now = self.venue.now()
            request = self.store.mutate(lambda state: runtime._reserve(state,
                runtime._cycle_proposal(state, context, now, entries_enabled=True), now))
        self.assertEqual(request['proposal']['card_id'], signal['occurrence_id'])
        with patch.object(hadar_dispatch, 'sign_l1_action') as signer:
            with self.assertRaisesRegex(hadar_dispatch.HadarDispatchError, 'HADAR_PILOT_ENTRY_FORMULA_DENIED'):
                hadar_dispatch.signed_payload(self.store, self.service.observer, request,
                                              self.owner, entries_enabled=True)
            signer.assert_not_called()
        self.assertNotIn('hadar_signature_claim', self.store.load()['requests'][request['request_id']])
        self.assertFalse(self.venue.sent)

    def test_account_collateral_blocks_before_reserving_an_order(self):
        signal = self.publish_next()
        self.venue.margin = '.01'
        self.service.tick()
        state = self.store.load()
        self.assertEqual(state['entry_blocked'][signal['occurrence_id']], 'INSUFFICIENT_AVAILABLE_COLLATERAL')
        self.assertFalse(state['requests'])
        self.assertFalse(self.venue.sent)

    def test_entry_switch_off_blocks_eligible_sol_on_an_empty_account(self):
        self.publish_next()
        self.env[release.ENTRY_ENV] = 'false'
        with patch.object(hadar_dispatch, 'sign_l1_action') as signer:
            self.assertEqual(self.service.tick()['status'], 'OBSERVED_NO_ACTION')
            signer.assert_not_called()
        self.assertFalse(self.store.load()['requests'])
        self.assertFalse(self.venue.sent)

    def test_reconciliation_commits_before_watch_reads_without_promoting_the_watch(self):
        signal = self.publish_next()
        self.venue.lose_reply = True
        self.assertEqual(self.service.tick()['status'], 'OUTCOME_UNKNOWN_RECONCILIATION_REQUIRED')
        peer = self.publish_next('xrp_liquidity_inverse', 'peer-after-timeout')
        self.assertEqual(self.service.tick()['status'], 'OBSERVED_NO_ACTION')
        state = self.store.load()
        own = state['requests'][state['trades'][signal['occurrence_id']]['entry_request']]
        self.assertEqual(own['observed_oid'], '100')
        self.assertNotIn(peer['occurrence_id'], state['trades'])
        self.assertEqual(state['readiness_decisions'][peer['occurrence_id']]['decision'],
                         'OBSERVATION_DEFERRED_FOR_SOL')
        self.assertEqual(set(self.venue.asset_reads), {'SOL'})
        self.assertEqual(self.service.tick()['status'], 'OBSERVED_NO_ACTION')
        state = self.store.load()
        self.assertEqual(state['readiness_decisions'][peer['occurrence_id']]['decision'], 'WOULD_ENTER')
        self.assertNotIn(peer['occurrence_id'], state['trades'])
        self.assertEqual(len(self.venue.sent), 1)

    def test_r2732_profit_lock_uses_closed_producer_candle(self):
        signal = formula_alert('r2732', approved_ms=SOURCE_TIME + 60_000)
        self.venue.margin = '200'
        # Seed an owned fill from the prior release, before enabling the pilot gate.
        with patch.object(hadar_dispatch, 'pilot_entry_allowed', return_value=True):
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
