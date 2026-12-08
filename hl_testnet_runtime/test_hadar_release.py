"""Isolated acceptance for the collector copy, relay and read-only release."""
from copy import deepcopy
import io
import json
import os
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from eth_account import Account
from hyperliquid.utils.signing import recover_agent_or_user_from_l1_action

import approved_alert_contract as contract
from approved_alert_fixtures import formula_alert, maxpain_alert, selected_formula_alert
from experimental_execution_fixtures import BASE as SOURCE_TIME

from . import experimental_plan_intake as intake
from . import experimental_execution_runtime as runtime
from .experimental_runtime_owner import OwnerError, ProcessLease
from .hadar_dispatch import HadarDispatchError, signed_payload
from . import hadar_release as release
from . import hadar_release_observation as observation
from . import hadar_signal_relay as relay
from .hadar_release_state import HadarJournal, HadarReadinessState, SCHEMA
from .postgres_journal import PostgresJournal
from .test_hadar_simulation_postgres import AccountVenue

CI = os.environ.get('HL_JOURNAL_CI_URL')
ADDRESS = '0x' + '1234' * 10
AGENT = '0x' + '5678' * 10
KEY = 'a1' * 32
FENCE = SOURCE_TIME - 600_000
MIGRATION = Path(__file__).with_name('sql') / 'hadar_approved_alert_delivery.sql'


class RawVenue:
    def __init__(self):
        self.now_ms = SOURCE_TIME + 70_000
        self.orders = []
        self.positions = []
        self.max_size = '30'
        self.margin = '50'
        self.link = ADDRESS
        self.agent = AGENT
        self.rate_limit = None
        self.attempts = []
        self.mark = '100'
        self.stale = False

    def now(self):
        return self.now_ms

    def read(self, name, address=None, *, user=None, coin=None):
        self.attempts.append(name)
        if name == self.rate_limit:
            error = ValueError('TEMPORARY_REST_LIMIT')
            error.http_status = 429
            error.retry_after = None
            raise error
        if name not in ('metaAndAssetCtxs', 'userRole'):
            assert (user or address) == ADDRESS
        if name == 'userRole':
            assert user == self.agent
            return {'role': 'agent', 'data': {'user': self.link}}
        if name == 'userAbstraction':
            if self.stale:
                self.now_ms += 16000
            return 'unifiedAccount'
        if name == 'clearinghouseState':
            return dict(marginSummary=dict(accountValue='1000', totalRawUsd='1000',
                totalMarginUsed='45', totalNtlPos='350'), withdrawable='70',
                assetPositions=[dict(position=dict(coin=symbol, szi=amount))
                                for symbol, amount in self.positions])
        if name == 'spotClearinghouseState':
            return {'balances': [dict(coin='USDC', token=0, total='1000', hold='900')]}
        if name == 'frontendOpenOrders':
            return deepcopy(self.orders)
        if name == 'metaAndAssetCtxs':
            return [dict(universe=[dict(name=symbol, szDecimals=2, maxLeverage=10)
                                   for symbol in observation.SYMBOLS]),
                    [dict(markPx=self.mark) for _ in observation.SYMBOLS]]
        if name == 'activeAssetData':
            return dict(coin=coin, user=ADDRESS, availableToTrade=[self.margin, '100'],
                        maxTradeSzs=[self.max_size, '40'], leverage=dict(type='cross', value=10),
                        markPx=self.mark)
        if name == 'userRateLimit':
            return dict(nRequestsUsed=1, nRequestsCap=10000, nRequestsSurplus=0)
        raise AssertionError(name)


class SignedVenue(AccountVenue):
    """Mock exchange that rejects a signature or action that would not verify."""
    def __init__(self, store, observer, owner):
        super().__init__(store.account)
        self.store, self.observer, self.owner = store, observer, owner
        self.entries_enabled = True
        self.envelopes = []

    def send(self, request, *, admission):
        payload = signed_payload(self.store, self.observer, request, self.owner,
            entries_enabled=self.entries_enabled)
        signer = recover_agent_or_user_from_l1_action(payload['action'], payload['signature'],
            None, payload['nonce'], payload['expiresAfter'], True)
        assert signer.lower() == self.observer.info.agent
        assert payload['action'] == request['proposal']['action']
        assert self.now() < payload['expiresAfter']
        self.envelopes.append(payload)
        return super().send(request, admission=admission)


class ConfigurationTests(unittest.TestCase):
    def test_explicit_database_and_off_switch(self):
        self.assertRaisesRegex(ValueError, 'DEDICATED_HADAR_DATABASE_REQUIRED', HadarJournal,
                               'postgresql://test:secret@dpg-dab7rc2d0e5s73dkb9l0-a/hl_hadar_prod')
        self.assertRaisesRegex(ValueError, 'HADAR_READINESS_MODE_REQUIRED', release.configuration,
                               {'HADAR_RELEASE_MODE': release.MODE, release.ENTRY_ENV: 'true'})
        self.assertRaisesRegex(ValueError, 'HADAR_READINESS_MODE_REQUIRED', release.configuration,
                               {'HADAR_RELEASE_MODE': release.MODE, 'HL_TESTNET_RUNTIME_MODE': 'secret'})

    def test_signer_derived_locally_and_linked_to_only_the_account(self):
        raw = RawVenue()
        env = {observation.KEY_ENV: 'never-print-this'}
        wallet_from_key = lambda key: SimpleNamespace(address=AGENT)
        self.assertEqual(observation.verify_signer(env, ADDRESS, raw, wallet_from_key=wallet_from_key),
                         'API_WALLET_LINK_VERIFIED')
        raw.link = '0x' + '9' * 40
        self.assertEqual(observation.verify_signer(env, ADDRESS, raw, wallet_from_key=wallet_from_key),
                         'API_WALLET_ACCOUNT_MISMATCH')
        self.assertEqual(observation.verify_signer(env, ADDRESS, raw,
            wallet_from_key=lambda key: SimpleNamespace(address=ADDRESS)), 'ACCOUNT_KEY_IS_NOT_API_WALLET')
        self.assertEqual(observation.verify_signer(env, ADDRESS, raw,
            wallet_from_key=lambda key: (_ for _ in ()).throw(ValueError(key))), 'API_WALLET_KEY_INVALID')


@unittest.skipUnless(CI, 'Requires disposable loopback PostgreSQL')
class DeliveryPostgresFixture(unittest.TestCase):
    def setUp(self):
        for target in ('http.client.HTTPSConnection', 'socket.create_connection',
                       'hyperliquid_testnet_executor._wallet', 'hyperliquid_testnet_executor._signed_body'):
            patcher = patch(target, side_effect=AssertionError('NO_LIVE_NETWORK_OR_SIGNING'))
            patcher.start()
            self.addCleanup(patcher.stop)
        self.journal = PostgresJournal.for_ci(CI)
        self.journal.bootstrap()
        with self.journal._transaction() as conn:
            conn.execute(f'DROP SCHEMA IF EXISTS {SCHEMA} CASCADE')
            conn.execute('DROP SCHEMA IF EXISTS hadar_alert_delivery CASCADE')
            conn.execute('DROP TABLE IF EXISTS public.approved_alert_execution_outbox_mainnet CASCADE')
            conn.execute('''CREATE TABLE public.approved_alert_execution_outbox_mainnet (
                source_key text NOT NULL, occurrence_id text NOT NULL, source_position_id text NOT NULL,
                payload_json text, source_sequence bigint NOT NULL,
                acknowledged_sequence bigint NOT NULL DEFAULT 0, canceled boolean NOT NULL DEFAULT false,
                PRIMARY KEY (source_key, occurrence_id))''')
        with self.journal._connect(autocommit=True) as conn:
            conn.execute(MIGRATION.read_text())
            conn.execute("INSERT INTO hadar_alert_delivery.source_scope VALUES ('test-scope')")
        self.store = HadarReadinessState.for_ci(self.journal, ADDRESS, FENCE)
        self.store.initialize_readiness()
        self.venue = RawVenue()
        self.outages = 0
        self.service = self.reopen()
        self.http = relay.Relay(self.journal._connect, KEY, clock=self.venue.now, post=self.deliver)

    def reopen(self):
        obs = observation.AccountObserver(ADDRESS, {observation.KEY_ENV: 'placeholder'},
            self.venue, self.venue, self.venue.now, wallet_from_key=lambda k: SimpleNamespace(address=AGENT))
        return release.Service(HadarReadinessState.for_ci(self.journal, ADDRESS, FENCE), obs, KEY)

    def deliver(self, body, headers):
        if self.outages:
            self.outages -= 1
            raise OSError('SIMULATED_HADAR_OUTAGE')
        status, receipt = release.serve(self.service, {
            'REQUEST_METHOD': 'POST', 'PATH_INFO': intake.PATH, 'QUERY_STRING': '',
            'CONTENT_TYPE': 'application/json', 'CONTENT_LENGTH': str(len(body)),
            'wsgi.input': io.BytesIO(body),
            'HTTP_X_PLAN_TIMESTAMP': headers['X-Plan-Timestamp'],
            'HTTP_X_PLAN_SIGNATURE': headers['X-Plan-Signature']})
        if status != '200 OK':
            raise ValueError('SIMULATED_HADAR_RECEIPT_UNAVAILABLE')
        return receipt

    def publish(self, msg, *, source_key='test-scope'):
        with self.journal._transaction() as conn:
            conn.execute('''INSERT INTO public.approved_alert_execution_outbox_mainnet
                  (source_key,occurrence_id,source_position_id,payload_json,source_sequence,canceled)
                  VALUES(%s,%s,'test-position',%s,%s,%s)
                  ON CONFLICT(source_key,occurrence_id) DO UPDATE SET
                    payload_json=EXCLUDED.payload_json, source_sequence=EXCLUDED.source_sequence,
                    canceled=EXCLUDED.canceled WHERE
                    approved_alert_execution_outbox_mainnet.source_sequence<EXCLUDED.source_sequence''',
                (source_key, msg['occurrence_id'], json.dumps(msg),
                 msg['source_sequence'], msg['kind'] == 'CANCEL'))

    def ack_yoav(self, msg):
        with self.journal._transaction() as conn:
            conn.execute('''UPDATE public.approved_alert_execution_outbox_mainnet
                SET acknowledged_sequence = %s, payload_json = NULL WHERE occurrence_id = %s''',
                (msg['source_sequence'], msg['occurrence_id']))

    def short(self, family='sol_sff1361', cycle='test'):
        return selected_formula_alert(family, reference_ms=SOURCE_TIME + 60_000, cycle=cycle)

    def signed_venue(self):
        owner = ProcessLease.for_ci(self.journal)
        self.addCleanup(owner.release)
        self.assertTrue(owner.acquire())
        fake_wallet_key = '37' * 32
        self.venue.agent = Account.from_key(fake_wallet_key).address.lower()
        observer = observation.AccountObserver(ADDRESS, {observation.KEY_ENV: fake_wallet_key},
            self.venue, self.venue, lambda: venue.now())
        venue = SignedVenue(self.store, observer, owner)
        venue.t = self.venue.now()
        return venue


class ReadinessPostgresTests(DeliveryPostgresFixture):
    def test_queue_compaction_outage_restart_and_shadow_end_to_end(self):
        sol = self.short()
        self.publish(sol)
        self.outages = 1
        self.assertEqual(self.http.tick()['failed'], 1)
        self.ack_yoav(sol)
        self.service = self.reopen()
        self.assertEqual(self.http.tick()['delivered'], 1)
        self.assertEqual(self.http.tick()['inspected'], 0)
        self.assertEqual(self.service.probe()['signer'], 'API_WALLET_LINK_VERIFIED')
        decision = self.service.tick()[sol['occurrence_id']]
        self.assertEqual((decision['decision'], decision['quantity']), ('WOULD_ENTER', '5.00'))
        self.assertEqual(decision['origin_expires_at'], sol['expires_at'])
        self.assertFalse(decision['execution_enabled'])
        ledger = self.store.load()
        self.assertEqual(len(ledger['sources']), 1)
        self.assertFalse(ledger['requests'])
        self.assertFalse(ledger['trades'])
        self.assertEqual(self.venue.attempts.count('activeAssetData'), 5)

    def test_xrp_conflict_uses_source_time_then_occurrence_id(self):
        first = formula_alert('r2732', approved_ms=SOURCE_TIME + 60_000)
        second = self.short('xrp_liquidity_inverse')
        candidates = sorted([first, second], key=lambda msg: (msg['source_at'], msg['occurrence_id']))
        for msg in reversed(candidates):
            self.publish(msg)
        self.http.tick()
        result = self.service.tick()
        self.assertEqual(result[candidates[0]['occurrence_id']]['decision'], 'WOULD_ENTER')
        self.assertEqual(result[candidates[1]['occurrence_id']]['decision'], 'SHARED_MARKET_INDEPENDENT_EXITS_NOT_ISOLATED')
        self.assertFalse(self.store.load()['requests'])

    def test_manual_observation_and_size_caps(self):
        sol, xrp = self.short(), self.short('xrp_liquidity_inverse')
        for msg in (sol, xrp):
            self.publish(msg)
        self.http.tick()
        self.venue.positions = [('SOL', '2')]
        self.venue.orders = [{'coin': 'SOL', 'oid': 99}]
        self.venue.max_size = '0.01'
        result = self.service.tick()
        self.assertEqual(result[sol['occurrence_id']]['decision'], 'MANUAL_OR_UNATTRIBUTED_MARKET_ACTIVITY')
        self.assertEqual(result[xrp['occurrence_id']]['decision'], 'ABOVE_VENUE_MAXIMUM_SIZE')
        self.venue.max_size = '30'
        self.venue.margin = '0.5'
        self.assertEqual(self.service.tick()[xrp['occurrence_id']]['decision'], 'INSUFFICIENT_AVAILABLE_COLLATERAL')
        self.venue.margin = '100'
        self.assertEqual(self.service.tick()[xrp['occurrence_id']]['decision'], 'WOULD_ENTER')
        self.assertEqual(self.venue.orders, [{'coin': 'SOL', 'oid': 99}])

    def test_rate_limit_and_stale_observation_expire_without_freshening(self):
        sol = self.short()
        self.publish(sol)
        self.http.tick()
        self.venue.rate_limit = 'frontendOpenOrders'
        self.assertEqual(self.service.tick()[sol['occurrence_id']]['decision'], 'WAITING_FOR_HYPERLIQUID_RATE_LIMIT')
        attempts = len(self.venue.attempts)
        self.venue.rate_limit = None
        self.venue.now_ms += 10_000
        self.service.tick()
        self.assertEqual(len(self.venue.attempts), attempts)
        self.venue.now_ms += 56_000
        self.venue.stale = True
        self.assertEqual(self.service.tick()[sol['occurrence_id']]['decision'], 'ENTRY_WINDOW_EXPIRED')
        self.assertFalse(self.store.load()['requests'])

    def test_dispatched_duplicate_and_expired_without_resigning_source_times(self):
        sol = self.short()
        self.publish(sol)
        self.venue.now_ms = contract.moment_ms(sol['expires_at']) + 3000
        self.assertEqual(self.http.tick()['delivered'], 1)
        raw = json.dumps(sol).encode()
        stamp = str(self.venue.now() // 1000)
        self.assertEqual(self.service.accept(raw, {'X-Plan-Timestamp': stamp,
            'X-Plan-Signature': intake.signature(KEY, stamp, raw)})['status'], 'DUPLICATE')
        stored = self.store.load()['readiness_decisions'][sol['occurrence_id']]
        self.assertEqual(stored['decision'], 'APPROVED_ALERT_EXPIRED_BEFORE_ACCEPTANCE')
        self.assertEqual(stored['origin_expires_at'], sol['expires_at'])

    def test_route_refuses_historical_formula_and_invalid_signature(self):
        historical = maxpain_alert(approved_ms=SOURCE_TIME + 60_000)
        self.publish(historical)
        self.assertEqual(self.http.tick()['inspected'], 0)
        raw = json.dumps(historical).encode()
        stamp = str(self.venue.now() // 1000)
        envelope = dict(REQUEST_METHOD='POST', PATH_INFO=intake.PATH, CONTENT_TYPE='application/json',
            CONTENT_LENGTH=str(len(raw)), HTTP_X_PLAN_TIMESTAMP=stamp, QUERY_STRING='')
        for signature, reason in [('z' * 64, 'HADAR_AUTHENTICATION_REQUIRED'),
                (intake.signature(KEY, stamp, raw), 'FORMULA_NOT_ROUTED_TO_HADAR')]:
            status, body = release.serve(self.service, {**envelope, 'wsgi.input': io.BytesIO(raw),
                                                        'HTTP_X_PLAN_SIGNATURE': signature})
            self.assertEqual((status, body['status']), ('403 Forbidden', reason))
        self.assertFalse(self.store.load()['sources'])

    def test_original_queue_to_unknown_venue_then_fill_and_protection_with_entries_halted(self):
        sol = self.short()
        self.publish(sol)
        self.assertEqual(self.http.tick()['delivered'], 1)
        self.assertEqual(self.service.tick()[sol['occurrence_id']]['decision'], 'WOULD_ENTER')
        mock_venue = self.signed_venue()
        first = runtime.IsolatedExecutionRuntime(self.store, mock_venue, mode=runtime.MODE)
        mock_venue.lose_reply = True
        self.assertEqual(first.run_once()['status'], 'OUTCOME_UNKNOWN_RECONCILIATION_REQUIRED')
        self.assertEqual(len(mock_venue.requests), 1)
        with self.assertRaisesRegex(HadarDispatchError, 'HADAR_EXACT_UNCLAIMED_REQUEST_REQUIRED'):
            signed_payload(self.store, mock_venue.observer, mock_venue.requests[0],
                mock_venue.owner, entries_enabled=True)
        self.service = self.reopen()
        mock_venue.store = self.service.store
        mock_venue.entries_enabled = False
        pending = self.short('xrp_liquidity_inverse', 'after-halt')
        self.publish(pending)
        self.assertEqual(self.http.tick()['delivered'], 1)
        restarted = runtime.IsolatedExecutionRuntime(self.service.store, mock_venue, mode=runtime.MODE)
        mock_venue.fill(mock_venue.oid('ENTRY'), '2')
        for _ in range(4):
            restarted.run_once(entries_enabled=False)
        saved = self.store.load()
        self.assertEqual({request['proposal']['leg']:request['phase'] for request in saved['requests'].values()},
                         {'ENTRY': 'OBSERVED', 'STOP': 'OBSERVED', 'TAKE_PROFIT': 'OBSERVED'})
        self.assertNotIn(pending['occurrence_id'], saved['trades'])
        self.assertEqual(len(mock_venue.requests), 3)
        self.assertEqual(len(mock_venue.envelopes), 3)
        self.assertEqual(len({payload['nonce'] for payload in mock_venue.envelopes}), 3)
        self.assertEqual(mock_venue.envelopes[0]['expiresAfter'],
            min(mock_venue.requests[0]['nonce'] + 15_000, contract.moment_ms(sol['expires_at'])))
        for leg in ('STOP', 'TAKE_PROFIT'):
            leg_order = mock_venue.orders[mock_venue.oid(leg)]['view']['wire_order']
            self.assertEqual(leg_order['s'], '2')
            self.assertTrue(leg_order['r'])

    def test_signed_full_fill_with_original_stop_and_take(self):
        sol = self.short()
        self.publish(sol)
        self.assertEqual(self.http.tick()['delivered'], 1)
        venue = self.signed_venue()
        worker = runtime.IsolatedExecutionRuntime(self.store, venue, mode=runtime.MODE)
        self.assertEqual(worker.run_once()['operation'], 'ENTRY')
        entry = venue.oid('ENTRY')
        quantity = venue.orders[entry]['view']['wire_order']['s']
        venue.fill(entry, quantity)
        for _ in range(3):
            worker.run_once()
        self.assertEqual([row['operation'] for row in venue.audit], ['ENTRY', 'CREATE_EXIT', 'CREATE_EXIT'])
        stop, take = (env['action']['orders'][0] for env in venue.envelopes[1:])
        self.assertEqual(stop['t']['trigger']['tpsl'], 'sl')
        self.assertEqual(take['t']['trigger']['tpsl'], 'tp')
        self.assertTrue(all(order['r'] and order['b'] and order['s'] == quantity for order in (stop, take)))
        saved = self.store.load()['trades'][sol['occurrence_id']]
        self.assertEqual((stop['p'], take['p']), (saved['prices']['stop'], saved['prices']['take_profit']))

    def test_wrong_wallet_stops_before_signature_claim_and_mock_transport(self):
        sol = self.short()
        self.publish(sol)
        self.assertEqual(self.http.tick()['delivered'], 1)
        venue = self.signed_venue()
        self.venue.link = '0x' + 'ab' * 20
        worker = runtime.IsolatedExecutionRuntime(self.store, venue, mode=runtime.MODE)
        self.assertEqual(worker.run_once()['status'], 'OUTCOME_UNKNOWN_RECONCILIATION_REQUIRED')
        self.assertFalse(venue.envelopes)
        self.assertFalse(venue.requests)
        saved = list(self.store.load()['requests'].values())
        self.assertEqual(len(saved), 1)
        self.assertNotIn('hadar_signature_claim_at_ms', saved[0])

    def test_owner_is_single_on_the_dedicated_postgres(self):
        first, second = (ProcessLease.for_ci(self.journal) for _ in range(2))
        self.addCleanup(second.release)
        self.addCleanup(first.release)
        self.assertTrue(first.acquire())
        with self.assertRaisesRegex(OwnerError, 'EXPERIMENTAL_OWNER_ALREADY_HELD'):
            second.acquire()
        self.assertTrue(first.verify())
        self.assertTrue(first.release())
        self.assertTrue(second.acquire())

    def test_new_cancellation_is_delivered_even_after_original_ack(self):
        msg = self.short()
        self.publish(msg)
        self.assertEqual(self.http.tick()['delivered'], 1)
        as_of = self.venue.now()
        canceled = contract.validate({**msg, 'kind': 'CANCEL', 'source_state': 'CANCELED',
            'cancel_reason': 'SOURCE_OBSERVATION_ENDED', 'source_as_of': contract.iso_ms(as_of),
            'source_sequence': as_of * 10 + contract.RANK['CANCEL']})
        self.publish(canceled)
        self.assertEqual(self.http.tick()['delivered'], 1)
        decision = self.store.load()['readiness_decisions'][msg['occurrence_id']]
        self.assertEqual(decision['decision'], 'SOURCE_OBSERVATION_ENDED')
        self.assertEqual(self.service.tick(), {})

    def test_another_producer_subscription_has_no_hadar_recipient(self):
        self.publish(self.short(), source_key='some-other-subscription')
        self.assertEqual(self.http.tick()['inspected'], 0)
        self.assertFalse(self.store.load()['sources'])
