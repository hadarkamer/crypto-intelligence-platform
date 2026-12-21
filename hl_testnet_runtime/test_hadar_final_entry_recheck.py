"""Hadar pre-transport recovery with actual SQLite transitions and fake venue.

The production gate and admission reducer are used; the real signer, network
and PostgreSQL are deliberately not involved in this test. The separate
production-path fixture covers those boundaries with simulated HTTP.
"""
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Lock
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import approved_alert_contract as contract
from approved_alert_fixtures import BASE, selected_formula_alert
from . import checks, hadar_compounding as compounding, hype_watch_execution as hype
from . import experimental_account_simulation as accounts
from . import hadar_execution as hadar
from .experimental_execution_state import ExecutionState
from .hadar_release_observation import AccountObserver, ReadWait, observation_failure_reason
from .hadar_execution_evidence import execution_context
from .request_budget import BudgetError
from .test_experimental_execution_runtime import SoftwareExchange, ROUTES


def hype_signal():
    ref = BASE
    msg = selected_formula_alert('sol_sff1361', reference_ms=ref,
                                 approved_ms=ref + 5000, cycle='final-recheck-fixture')
    msg.update(family='hype_watch_liq4050', rule_id=hype.RULE, symbol='HYPE',
               entry='100', stop='102', take_profit='98', original_target=None,
               expires_at=contract.iso_ms(ref + 60000))
    msg['policy'] = dict(name=hype.RULE + '_V1', entry_kind='NEXT_FULL_MINUTE_IOC',
        source_price='HYPERLIQUID_HYPE_PERPETUAL_TRADE_1M',
        entry_expires_at=msg['expires_at'], holding_time_limit_ms=86400000)
    msg['proof'].update(timeframe='24h', source_target=None)
    msg['occurrence_id'] = contract.occurrence_id(msg)
    return contract.validate(msg)


class FakeVenue(SoftwareExchange):
    def __init__(self, store):
        super().__init__(BASE + 10000)
        self.store = store
        self.account = ROUTES['short_account']['account']
        self.reads = 0
        self.on_read = lambda number, state, context: None
        self.observer = SimpleNamespace(retry_at=0, public=None)
        self.budget = Mock()
        self.budget.capacity.return_value = {'eligible': True}
        self.owner = SimpleNamespace(verify=Mock())
        self.sent = 0
        self.wait_status = None

    def entries_enabled(self):
        return True

    def collect(self, state):
        self.reads += 1
        context = super().collect(state)
        context['inventory_accounts'] = [self.account]
        context['unverified_lanes'] = {}
        context['rejected_requests'] = []
        context['source_archive_errors'] = {}
        for evidence in context['entry_accounts'].values():
            evidence.update(available_collateral_usd='1000', leverage=10, max_trade_size='1000')
        self.on_read(self.reads, state, context)
        return context

    def send(self, request):
        # Exactly the fake transport boundary: no signing or external I/O.
        self.sent += 1
        return super().send(request, admission=Mock())


class FinalEntryRecheckTests(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        for target in ('http.client.HTTPSConnection', 'socket.create_connection'):
            guard = patch(target, side_effect=AssertionError('NO_LIVE_NETWORK'))
            guard.start()
            self.addCleanup(guard.stop)
        guard = patch('hl_testnet_runtime.hadar_execution.signed_payload',
                      side_effect=AssertionError('NO_LIVE_SIGNING'))
        guard.start()
        self.addCleanup(guard.stop)
        self.store = ExecutionState(Path(tmp.name)/'hadar.isolated-experimental.sqlite3')
        self.store.initialize(ROUTES, not_before_ms=BASE-60000)
        self.store.initialize_history()
        account = ROUTES['short_account']['account']
        def seed(state):
            state['routes'] = dict(long_account=account, short_account=account)
            state['account_policy'] = accounts.account_policy('hadar', accounts.ACTIVE_SHORTS)
            state[compounding.LEDGER] = dict(ready=True, backfill_pending={}, backfill_receipts={},
                portfolios={row[1]: dict(balance_usd='100', revision=0)
                            for row in state['account_policy']['roster']})
        self.store.mutate(seed)
        self.venue = FakeVenue(self.store)
        # Explicitly avoid the production constructor (which requires the real
        # PostgreSQL/owner/budget composition). All methods under test are real.
        self.worker = object.__new__(hadar.HadarExecutionRuntime)
        self.worker.store, self.worker.venue = self.store, self.venue
        self.worker._cycle_lock = Lock()
        self.signal = hype_signal()
        self.worker.receive([self.signal])

    def cycle(self):
        return self.worker.run_once(entries_enabled=True)

    def fail(self, reason='HADAR_HYPERLIQUID_READ_FAILED'):
        def on_read(number, state, context):
            if number == 2:
                raise accounts.ObservationUnavailable('WAITING_FOR_FRESH_ACCOUNT_OBSERVATION', reason=reason)
        self.venue.on_read = on_read

    def events(self, kind):
        return [e for e in self.store.load()['events'] if e['kind'] == kind]

    def request(self):
        return next(iter(self.store.load()['requests'].values()))

    def assert_unsent(self, reason, *, reads):
        self.assertEqual(self.venue.reads, reads)
        self.assertEqual(self.venue.sent, 0)
        self.assertEqual(self.request()['phase'], 'ABORTED_UNSENT')
        self.assertTrue(self.request()['certified_unsent'])
        self.assertEqual(self.request()['unsent_reason'], reason)
        self.assertEqual(self.events('ABORTED_UNSENT')[-1]['reason'], reason)

    def test_transient_final_read_recovers_same_attempt_and_protects(self):
        self.fail()
        self.assertEqual(self.cycle()['operation'], 'ENTRY')
        self.assertEqual(self.venue.reads, 3)
        self.assertEqual(self.venue.sent, 1)
        self.assertEqual(len(self.store.load()['requests']), 1)
        self.assertEqual(self.events('FINAL_ENTRY_RECHECK_REQUIRED')[0]['reason'],
                         'HADAR_HYPERLIQUID_READ_FAILED')
        self.assertEqual(len(self.events('FINAL_ENTRY_RECHECK_PASSED')), 1)
        self.assertEqual(self.request()['proposal']['source_expires_at'], self.signal['expires_at'])
        self.assertEqual(Decimal(self.store.load()['trades'][self.signal['occurrence_id']]
                                 ['simulation_risk']['planned_usd']), Decimal('5'))
        self.worker.receive([self.signal])
        for _ in range(4):
            self.cycle()
        self.assertEqual(sum(r['proposal']['operation'] == 'ENTRY' for r in self.venue.requests), 1)
        self.assertEqual([self.venue.orders[oid]['leg'] for oid in self.venue.orders],
                         ['ENTRY', 'STOP', 'TAKE_PROFIT'])

    def test_reader_failure_propagates_through_real_venue_collect(self):
        observer = AccountObserver(self.venue.account, {}, Mock(), Mock(), self.venue.now)
        live_adapter = object.__new__(hadar.HadarVenue)
        live_adapter.observer, live_adapter.now, live_adapter.store = observer, observer.now, self.store
        def fail(number, state, context):
            if number == 2:
                error = checks.Blocked('READ_UNAVAILABLE')
                error.http_status = 503
                with patch.object(observer, '_observe', side_effect=error):
                    live_adapter.collect(state)
        self.venue.on_read = fail
        self.assertEqual(self.cycle()['operation'], 'ENTRY')
        self.assertEqual(self.venue.reads, 3)
        self.assertEqual(self.venue.sent, 1)
        self.assertEqual(self.events('FINAL_ENTRY_RECHECK_REQUIRED')[0]['reason'],
                         'HADAR_HYPERLIQUID_HTTP_503')

    def test_revision_change_refreshes_then_sends_once(self):
        def change(number, state, context):
            if number == 2:
                self.store.mutate(lambda current: None)
        self.venue.on_read = change
        self.assertEqual(self.cycle()['operation'], 'ENTRY')
        self.assertEqual(self.venue.reads, 3)
        self.assertEqual(self.venue.sent, 1)
        event = self.events('FINAL_ENTRY_RECHECK_REQUIRED')[0]
        self.assertEqual(event['reason'], 'HADAR_INTERNAL_REVISION_CHANGED')
        self.assertNotEqual(event['basis_revision'], event['current_revision'])

    def test_second_transient_failure_never_retries_third_time(self):
        def fail(number, state, context):
            if number >= 2:
                raise accounts.ObservationUnavailable('WAITING_FOR_FRESH_ACCOUNT_OBSERVATION',
                                                      reason='HADAR_HYPERLIQUID_HTTP_503')
        self.venue.on_read = fail
        self.assertEqual(self.cycle()['status'], 'CANCELED_BEFORE_TRANSPORT')
        self.assert_unsent('HADAR_HYPERLIQUID_HTTP_503', reads=3)
        self.assertEqual(len(self.events('FINAL_ENTRY_RECHECK_REQUIRED')), 1)

    def incomplete_or_stale(self, key, value, expected):
        def change(number, state, context):
            if number == 2:
                context[key] = value
        self.venue.on_read = change
        self.assertEqual(self.cycle()['operation'], 'ENTRY')
        self.assertEqual(self.venue.reads, 3)
        self.assertEqual(self.venue.sent, 1)
        self.assertEqual(self.events('FINAL_ENTRY_RECHECK_REQUIRED')[0]['reason'], expected)

    def test_stale_evidence_reports_exact_code_and_recovers(self):
        self.incomplete_or_stale('inventory_at_ms', BASE-90000, 'HADAR_ACCOUNT_OBSERVATION_STALE')

    def test_incomplete_inventory_reports_exact_code_and_recovers(self):
        self.incomplete_or_stale('inventory_complete', False, 'HADAR_ACCOUNT_INVENTORY_INCOMPLETE')

    def test_rate_limit_is_not_retried(self):
        self.fail('WAITING_FOR_HYPERLIQUID_RATE_LIMIT')
        self.assertEqual(self.cycle()['status'], 'CANCELED_BEFORE_TRANSPORT')
        self.assert_unsent('WAITING_FOR_HYPERLIQUID_RATE_LIMIT', reads=2)
        self.venue.budget.capacity.assert_not_called()

    def test_budget_denied_before_second_observation(self):
        self.fail()
        self.venue.budget.capacity.return_value = {'eligible': False}
        self.assertEqual(self.cycle()['status'], 'CANCELED_BEFORE_TRANSPORT')
        self.assert_unsent('TESTNET_REQUEST_BUDGET_EXHAUSTED', reads=2)
        self.assertEqual(self.events('FINAL_ENTRY_RECHECK_REQUIRED')[0]['reason'],
                         'HADAR_HYPERLIQUID_READ_FAILED')

    def test_no_retry_for_insufficient_exchange_action_headroom(self):
        def headroom(number, state, context):
            if number == 2:
                context['entry_accounts'][self.signal['occurrence_id']]['action_headroom'] = 0
        self.venue.on_read = headroom
        self.assertEqual(self.cycle()['status'], 'CANCELED_BEFORE_TRANSPORT')
        self.assert_unsent('ENTRY_ACTION_HEADROOM_INSUFFICIENT', reads=2)

    def test_risk_change_during_recheck_blocks_send(self):
        def change(number, state, context):
            if number == 2:
                self.store.mutate(lambda current: current[compounding.LEDGER]['portfolios'][hype.RULE].update(
                    balance_usd='90', revision=1))
        self.venue.on_read = change
        self.assertEqual(self.cycle()['status'], 'CANCELED_BEFORE_TRANSPORT')
        self.assert_unsent('FINAL_SIMULATION_RISK_CHANGED', reads=3)

    def test_new_venue_collateral_refuses_recovery(self):
        def change(number, state, context):
            if number == 2:
                raise accounts.ObservationUnavailable('WAITING_FOR_FRESH_ACCOUNT_OBSERVATION',
                                                      reason='HADAR_HYPERLIQUID_READ_FAILED')
            if number == 3:
                context['entry_accounts'][self.signal['occurrence_id']]['available_collateral_usd'] = '0'
        self.venue.on_read = change
        self.assertEqual(self.cycle()['status'], 'CANCELED_BEFORE_TRANSPORT')
        self.assert_unsent('INSUFFICIENT_AVAILABLE_COLLATERAL', reads=3)

    def test_original_window_expires_during_retry(self):
        deadline = contract.moment_ms(self.signal['expires_at'])
        self.venue.t = deadline-1200
        def change(number, state, context):
            if number == 2:
                raise accounts.ObservationUnavailable('WAITING_FOR_FRESH_ACCOUNT_OBSERVATION',
                                                      reason='HADAR_HYPERLIQUID_READ_FAILED')
            if number == 3:
                self.venue.t = deadline
        self.venue.on_read = change
        self.assertEqual(self.cycle()['status'], 'CANCELED_BEFORE_TRANSPORT')
        self.assert_unsent('SOURCE_NOT_ACTIVE_AT_TRANSPORT', reads=3)
        self.cycle()
        self.assertEqual(self.venue.sent, 0)
        self.assertEqual(len(self.store.load()['requests']), 1)

    def test_claim_appearing_during_final_read_is_uncertain_not_unsent(self):
        def claim(number, state, context):
            if number == 2:
                rid = next(iter(state['requests']))
                self.store.mutate(lambda current: current['requests'][rid].update(hadar_signature_claim='other'))
        self.venue.on_read = claim
        self.assertEqual(self.cycle()['status'], 'OUTCOME_UNKNOWN_RECONCILIATION_REQUIRED')
        self.assertEqual(self.venue.reads, 2)
        self.assertEqual(self.venue.sent, 0)
        self.assertEqual(self.request()['phase'], 'OUTCOME_UNKNOWN')
        self.assertNotIn('certified_unsent', self.request())
        self.assertEqual(self.events('FINAL_ENTRY_CHECK_WITHHELD')[0]['reason'], 'HADAR_PREVIOUS_SUBMISSION_UNCERTAIN')

    def test_previous_cloid_observed_even_terminal_is_not_retried(self):
        def order(number, state, context):
            if number == 2:
                req = next(iter(state['requests'].values()))
                context['snapshots'][0]['orders'].append(dict(oid='42',
                    cloid=req['proposal']['action']['orders'][0]['c'], status='CANCELED', fills=[]))
        self.venue.on_read = order
        self.assertEqual(self.cycle()['status'], 'OUTCOME_UNKNOWN_RECONCILIATION_REQUIRED')
        self.assertEqual(self.venue.sent, 0)
        self.assertEqual(self.venue.reads, 2)
        self.assertNotIn('certified_unsent', self.request())

    def test_order_lookup_evidence_with_unparseable_order_withholds(self):
        def order(number, state, context):
            if number == 2:
                reader = Mock()
                reader.read.side_effect = lambda kind, *args, **kwargs: (
                    [] if kind == 'userFillsByTime' else {'status': 'order', 'order': {}})
                observer = SimpleNamespace(account=self.venue.account, public=reader, now=self.venue.now)
                execution_context(self.store, observer, state, {'raw_open_orders': []}, context)
                self.assertEqual(context['order_status_seen_requests'], list(state['requests']))
                self.assertTrue(context['lane_observation_errors'])
        self.venue.on_read = order
        self.assertEqual(self.cycle()['status'], 'OUTCOME_UNKNOWN_RECONCILIATION_REQUIRED')
        self.assertEqual(self.venue.sent, 0)
        self.assertEqual(self.venue.reads, 2)
        self.assertNotIn('certified_unsent', self.request())

    def test_cancel_during_recheck_budget_never_reads_or_sends_again(self):
        self.fail()
        def cancel(**kwargs):
            self.store.mutate(lambda state: state['sources'][self.signal['occurrence_id']].update(
                entry_permission='RETIRED', terminal_reason='SOURCE_OBSERVATION_ENDED'))
            return {'eligible': True}
        self.venue.budget.capacity.side_effect = cancel
        self.assertEqual(self.cycle()['status'], 'CANCELED_BEFORE_TRANSPORT')
        self.assert_unsent('SOURCE_NOT_ACTIVE_AT_TRANSPORT', reads=2)

    def test_second_revision_change_is_not_retried(self):
        def change(number, state, context):
            if number >= 2:
                self.store.mutate(lambda current: None)
        self.venue.on_read = change
        self.assertEqual(self.cycle()['status'], 'CANCELED_BEFORE_TRANSPORT')
        self.assert_unsent('HADAR_INTERNAL_REVISION_CHANGED', reads=3)
        self.assertEqual(len(self.events('FINAL_ENTRY_RECHECK_REQUIRED')), 1)

    def test_recovery_then_reply_loss_never_retries_transport(self):
        self.fail()
        self.venue.lose_reply = True
        self.assertEqual(self.cycle()['status'], 'OUTCOME_UNKNOWN_RECONCILIATION_REQUIRED')
        self.assertEqual(self.venue.sent, 1)
        self.assertEqual(self.request()['phase'], 'OUTCOME_UNKNOWN')
        self.assertNotIn('certified_unsent', self.request())
        for _ in range(4):
            self.cycle()
        self.assertEqual(sum(r['proposal']['operation'] == 'ENTRY' for r in self.venue.requests), 1)


class ObservationReasonTests(unittest.TestCase):
    def test_fixed_cause_classification_does_not_preserve_remote_text(self):
        transport = checks.Blocked('READ_UNAVAILABLE')
        bad_gateway = checks.Blocked('READ_UNAVAILABLE')
        bad_gateway.http_status = 503
        limited = checks.Blocked('READ_UNAVAILABLE')
        limited.http_status = 429
        for exc, expected in (
            (transport, 'HADAR_HYPERLIQUID_READ_FAILED'),
            (bad_gateway, 'HADAR_HYPERLIQUID_HTTP_503'),
            (limited, 'WAITING_FOR_HYPERLIQUID_RATE_LIMIT'),
            (BudgetError('TESTNET_REQUEST_BUDGET_EXHAUSTED'), 'TESTNET_REQUEST_BUDGET_EXHAUSTED'),
            (checks.Blocked('INVALID_RESPONSE'), 'INVALID_RESPONSE'),
            (checks.Blocked('ENTRY_ACTION_HEADROOM_INSUFFICIENT'), 'ENTRY_ACTION_HEADROOM_INSUFFICIENT'),
            (ValueError('private payload not safe to log'), 'HADAR_ACCOUNT_OBSERVATION_DATA_INVALID')):
            with self.subTest(expected=expected):
                self.assertEqual(observation_failure_reason(exc), expected)
                observer = AccountObserver(ROUTES['short_account']['account'], {}, Mock(), Mock(), lambda: BASE)
                with patch.object(observer, '_observe', side_effect=exc):
                    with self.assertRaises(ReadWait) as raised:
                        observer.observe({'HYPE'})
                self.assertEqual(raised.exception.reason, expected)


if __name__ == '__main__':
    unittest.main()
