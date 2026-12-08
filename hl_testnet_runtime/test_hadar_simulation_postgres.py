"""Signed intake, durable per-account routing and mock venue end to end."""
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from copy import deepcopy
from decimal import Decimal, ROUND_DOWN
import json
import os
import unittest
from unittest.mock import patch

import approved_alert_contract as contract
from approved_alert_fixtures import formula_alert, maxpain_alert, selected_formula_alert
from experimental_execution_fixtures import BASE as DECISION
from . import experimental_account_simulation as accounts
from . import experimental_execution_runtime as runtime
from . import experimental_plan_intake as intake
from .experimental_execution_gateway import IsolatedGateway
from .experimental_execution_state import PostgresExecutionState, StateError
from .experimental_simulation_fanout import SimulationFanout, SCHEMA
from .postgres_journal import PostgresJournal
from .test_experimental_execution_runtime import SoftwareExchange, META
from .test_hype_watch_execution import hype_alert

CI = os.environ.get('HL_JOURNAL_CI_URL')
ACCOUNT = {'hadar': '0x' + '1a' * 20, 'short_account': '0x' + '2b' * 20,
           'long_account': '0x' + '3c' * 20}
SOURCE_KEY = 'a1' * 32
BASE = DECISION + 120_000
FENCE = BASE - 600_000


class RateLimited(ValueError):
    http_status = 429


class SimulationPolicyTests(unittest.TestCase):
    def test_planned_risk_and_collateral_boundaries(self):
        state = {'account_policy': accounts.account_policy('hadar', accounts.ACTIVE_SHORTS)}
        source = selected_formula_alert('sol_sff1361')
        risk = accounts.risk_snapshot(state, source)
        self.assertEqual((risk['balance_usd'], Decimal(risk['planned_usd'])), ('100', Decimal(5)))
        context = {'metadata': META}
        balance = {'available_collateral_usd': '1', 'leverage': 10}
        terms = {'entry': Decimal(100), 'mark': Decimal(100)}
        self.assertEqual(accounts.collateral_reason(context, balance, 'SOL',
            quantity=Decimal('.09'), **terms), 'BELOW_VENUE_MINIMUM_NOTIONAL')
        self.assertIsNone(accounts.collateral_reason(context, balance, 'SOL',
            quantity=Decimal('.1'), **terms))
        self.assertEqual(accounts.collateral_reason(context, balance, 'SOL',
            quantity=Decimal('.11'), **terms), 'INSUFFICIENT_AVAILABLE_COLLATERAL')


class AccountVenue(SoftwareExchange):
    def __init__(self, account):
        super().__init__(BASE + 10_000)
        self.account = account
        self.reads = 0
        self.collateral = Decimal('1000')
        self.manual_collateral = Decimal(0)
        self.stale = False
        self.failed_reads = set()
        self.after_read = None
        self.audit = []

    def collect(self, state):
        self.reads += 1
        if self.reads in self.failed_reads:
            raise RateLimited()
        context = super().collect(state)
        context['inventory_accounts'] = [self.account]
        margin = self.manual_collateral + sum(
            Decimal(row['view']['wire_order']['s']) * Decimal(row['view']['wire_order']['p']) / 10
            for row in self.orders.values() if row['leg'] == 'ENTRY' and
            row['view']['status'] in ('OPEN', 'FILLED'))
        for evidence in context['entry_accounts'].values():
            evidence.update(available_collateral_usd=str(max(Decimal(0), self.collateral - margin)),
                            leverage=10)
        if self.stale:
            context['inventory_at_ms'] -= 16_000
        if self.after_read:
            self.after_read(context)
        return context

    def send(self, request, *, admission):
        proposal = request['proposal']
        if proposal['account'] != self.account:
            raise AssertionError('CROSS_ACCOUNT_TRANSPORT')
        self.audit.append(dict(account=self.account, request=request['request_id'],
                               operation=proposal['operation'], at_ms=self.t))
        return super().send(request, admission=admission)

    def manual(self, symbol, *, position):
        oid = '9001'
        order = dict(s='1', b=True, r=False, a=next(
            i for i, row in enumerate(META['universe']) if row['name'] == symbol),
            c='0x' + '6' * 32, p='100', t={'limit': {'tif': 'Gtc'}})
        self.orders[oid] = dict(account=self.account, symbol=symbol, leg='MANUAL',
            view=dict(oid=oid, cloid=order['c'], wire_order=order,
                      status='OPEN', at_ms=self.t, fills=[]))
        if position:
            self.fill(oid, '1')
        self.manual_collateral = Decimal('60')
        return oid


@unittest.skipUnless(CI, 'Requires disposable loopback PostgreSQL')
class HadarSimulationTests(unittest.TestCase):
    def setUp(self):
        for target in ('http.client.HTTPSConnection', 'socket.create_connection',
                       'hyperliquid_testnet_executor._wallet',
                       'hyperliquid_testnet_executor._signed_body'):
            guard = patch(target, side_effect=AssertionError('NO_LIVE_EXCHANGE_OR_SIGNER'))
            guard.start()
            self.addCleanup(guard.stop)
        self.journal = PostgresJournal.for_ci(CI)
        self.journal.bootstrap()
        with self.journal._transaction() as conn:
            conn.execute(f'DROP SCHEMA IF EXISTS {SCHEMA} CASCADE')
            for address in ACCOUNT.values():
                store = PostgresExecutionState(self.journal, account=address)
                conn.execute(f'DROP SCHEMA IF EXISTS {store.schema} CASCADE')
        self.venues = {recipient: AccountVenue(address) for recipient, address in ACCOUNT.items()}
        self.stores = {}
        self.gateways = {}
        for recipient in ACCOUNT:
            store = self.open_store(recipient)
            roster = {'hadar': accounts.ACTIVE_SHORTS | {accounts.REHEARSAL_LONG},
                      'short_account': accounts.ACTIVE_SHORTS, 'long_account': ()}[recipient]
            store.initialize_account(recipient=recipient, roster=roster, not_before_ms=FENCE)
            store.initialize_history()
            self.stores[recipient] = store
            self.restart(recipient)
        self.fanout = self.open_fanout()
        self.fanout.initialize()

    def open_store(self, recipient):
        return PostgresExecutionState(PostgresJournal.for_ci(CI), account=ACCOUNT[recipient])

    def restart(self, recipient):
        worker = runtime.IsolatedExecutionRuntime(self.open_store(recipient),
            self.venues[recipient], mode=runtime.MODE)
        key = {'hadar': 'c1', 'short_account': 'c2', 'long_account': 'c3'}[recipient] * 32
        self.gateways[recipient] = IsolatedGateway(worker, key=key, mode=runtime.MODE)
        return worker

    def open_fanout(self):
        return SimulationFanout(PostgresJournal.for_ci(CI), source_key=SOURCE_KEY,
            gateways=self.gateways.values(), clock=self.venues['hadar'].now, not_before_ms=FENCE)

    def publish(self, msg):
        raw = json.dumps(msg, sort_keys=True, separators=(',', ':')).encode()
        stamp = str(self.venues['hadar'].now() // 1000)
        return self.fanout.accept_authenticated(raw, {'X-Plan-Timestamp': stamp,
            'X-Plan-Signature': intake.signature(SOURCE_KEY, stamp, raw)})

    def deliver(self, *recipients):
        return [self.fanout.deliver_one(ACCOUNT[recipient]) for recipient in recipients]

    def cycle(self, recipient, count=1):
        for _ in range(count):
            result = self.gateways[recipient].runtime.run_once()
        return result

    def entries(self, recipient):
        return [r for r in self.venues[recipient].requests if r['proposal']['operation'] == 'ENTRY']

    def short(self, family='sol_sff1361', cycle='shared'):
        return selected_formula_alert(family, reference_ms=BASE, cycle=cycle)

    def finish(self, recipient, msg, *, fill_quantity=None):
        venue = self.venues[recipient]
        entry_oid = venue.oid('ENTRY')
        entry = venue.orders[entry_oid]['view']['wire_order']
        if venue.orders[entry_oid]['view']['status'] == 'OPEN':
            venue.fill(entry_oid, entry['s'] if fill_quantity is None else fill_quantity)
        self.cycle(recipient, 3)
        state = self.stores[recipient].load()
        trade = state['trades'][msg['occurrence_id']]
        actual_fill = sum(Decimal(fill['quantity']) for fill in trade['entry_fills'].values())
        self.assertEqual(actual_fill, Decimal(fill_quantity or entry['s']))
        self.assertEqual(trade['account'], ACCOUNT[recipient])
        self.assertEqual(trade['phase'], 'OPEN')
        self.assertEqual(set(trade['order_legs'].values()), {'ENTRY', 'STOP', 'TAKE_PROFIT'})
        self.assertEqual(trade['orders'][entry_oid]['wire_order']['b'], msg['side'] == 'LONG')
        for leg, field in [('STOP', 'stop'), ('TAKE_PROFIT', 'take_profit')]:
            oid = venue.oid(leg)
            order = trade['orders'][oid]['wire_order']
            self.assertEqual(Decimal(order['s']), actual_fill)
            self.assertEqual(order['p'], trade['prices'][field])
            self.assertEqual(order['b'], msg['side'] == 'SHORT')
            self.assertTrue(order['r'])
            self.assertEqual(trade['orders'][oid]['status'], 'OPEN')
        requests = [row for row in state['requests'].values() if row['proposal']['card_id'] == msg['occurrence_id']]
        self.assertEqual(len(requests), 3)
        self.assertTrue(all(row['phase'] == 'OBSERVED' for row in requests))
        evidence = dict(recipient=recipient, account=ACCOUNT[recipient], occurrence=msg['occurrence_id'],
            rule=msg['rule_id'], side=msg['side'],
            source_admitted_at=state['sources'][msg['occurrence_id']]['created_at'],
            source_deadline=msg['expires_at'], filled=str(actual_fill), risk=trade['simulation_risk'],
            simulated_sent=venue.audit, orders=[
                {**{key: row['proposal'][key] for key in ('account', 'leg', 'quantity')},
                 'request': row['request_id'], 'ack': row['reply'], 'observed_oid': row['observed_oid']}
                for row in sorted(requests, key=lambda row:row['attempt_at_ms'])])
        if os.environ.get('HADAR_SIM_EVIDENCE') == '1':
            print('HADAR_SIM_ACCOUNT_EVIDENCE=' + json.dumps(evidence, sort_keys=True), flush=True)
        return trade

    def test_shared_alert_allocations_and_source_commit_survive_peer_failure(self):
        msg = self.short()
        self.assertEqual(self.publish(msg)['status'], 'RECORDED')
        self.assertEqual(self.publish(msg)['status'], 'DUPLICATE')
        with self.journal._transaction() as conn:
            rows = conn.execute(f'SELECT account,receipt FROM {SCHEMA}.delivery').fetchall()
        self.assertCountEqual(rows, [(address, None) for address in ACCOUNT.values()])
        with patch.object(self.gateways['hadar'], 'accept_authenticated', side_effect=StateError('INBOX_UNAVAILABLE')):
            with self.assertRaisesRegex(StateError, 'INBOX_UNAVAILABLE'):
                self.deliver('hadar')
            self.deliver('short_account', 'long_account')
            self.assertEqual(self.cycle('short_account')['operation'], 'ENTRY')
            self.cycle('long_account')
            self.assertFalse(self.entries('long_account'))
        self.assertNotIn(msg['occurrence_id'], self.stores['hadar'].load()['sources'])
        self.fanout = self.open_fanout()
        self.deliver('hadar')
        self.assertEqual(self.cycle('hadar')['operation'], 'ENTRY')
        for recipient, size, allocation in [('hadar', Decimal(5), '100'), ('short_account', Decimal(2), '40')]:
            trade = self.finish(recipient, msg)
            self.assertEqual(Decimal(trade['quantity']), size)
            self.assertEqual(trade['simulation_risk']['balance_usd'], allocation)
            self.assertEqual(len(self.entries(recipient)), 1)
        self.assertNotEqual(self.entries('hadar')[0]['proposal']['action']['orders'][0]['c'],
                            self.entries('short_account')[0]['proposal']['action']['orders'][0]['c'])
        with self.journal._transaction() as conn:
            rows = conn.execute(f'SELECT account,receipt FROM {SCHEMA}.delivery').fetchall()
        self.assertEqual(len(rows), 3)
        self.assertTrue(all(row[1]['status'] == 'RECORDED' for row in rows))

    def test_hadar_only_legacy_long_rounded_and_protects_partial_fill(self):
        msg = maxpain_alert(approved_ms=BASE)
        self.publish(msg)
        self.deliver(*ACCOUNT)
        for recipient in ACCOUNT:
            self.cycle(recipient)
        self.assertEqual([len(self.entries(recipient)) for recipient in ACCOUNT], [1, 0, 0])
        for peer in ('short_account', 'long_account'):
            state = self.stores[peer].load()
            self.assertEqual(state['entry_blocked'][msg['occurrence_id']], 'FORMULA_NOT_ALLOWED_FOR_ACCOUNT')
            self.assertFalse(state['requests'])
        trade = self.finish('hadar', msg, fill_quantity='1.23')
        stop_distance = abs(Decimal(trade['prices']['entry']) - Decimal(trade['prices']['stop']))
        self.assertEqual(Decimal(trade['quantity']), (Decimal(5) / stop_distance).quantize(
            Decimal('0.01'), rounding=ROUND_DOWN))
        self.assertLessEqual(stop_distance * Decimal(trade['quantity']), Decimal(5))
        self.assertGreater(stop_distance * (Decimal(trade['quantity']) + Decimal('.01')), Decimal(5))

    def test_manual_position_blocks_sol_and_free_collateral_allows_xrp(self):
        self.check_manual(position=True)

    def test_manual_open_order_blocks_sol_and_free_collateral_allows_xrp(self):
        self.check_manual(position=False)

    def check_manual(self, *, position):
        venue = self.venues['hadar']
        oid = venue.manual('SOL', position=position)
        before = deepcopy(venue.orders[oid])
        venue.collateral = Decimal('61')  # $1 free once manual exposure is counted.
        sol, xrp = self.short(), self.short('xrp_liquidity_inverse', 'independent')
        for msg in (sol, xrp):
            self.publish(msg)
            self.deliver('hadar', 'short_account')
        self.cycle('hadar')
        saved = self.stores['hadar'].load()
        self.assertEqual(saved['entry_blocked'][sol['occurrence_id']], 'MANUAL_OR_UNATTRIBUTED_MARKET_ACTIVITY')
        self.assertEqual(saved['entry_blocked'][xrp['occurrence_id']], 'INSUFFICIENT_AVAILABLE_COLLATERAL')
        self.assertFalse(self.entries('hadar'))
        self.assertEqual(self.cycle('short_account')['operation'], 'ENTRY')
        venue.collateral = Decimal('300')
        self.cycle('hadar')
        self.assertEqual([r['proposal']['symbol'] for r in self.entries('hadar')], ['XRP'])
        self.finish('hadar', xrp)
        self.assertEqual(before, venue.orders[oid])

    def test_429_and_stale_read_leave_yoav_protection_continuing(self):
        msg = self.short()
        self.publish(msg)
        self.deliver('hadar', 'short_account')
        self.cycle('short_account')
        venue = self.venues['hadar']
        venue.failed_reads.add(1)
        self.assertEqual(self.cycle('hadar')['status'], 'WAITING_FOR_FRESH_ACCOUNT_OBSERVATION')
        self.assertEqual(self.cycle('short_account')['status'], 'OBSERVED_NO_ACTION')
        venue.stale = True
        self.assertEqual(self.cycle('hadar')['status'], 'WAITING_FOR_FRESH_ACCOUNT_OBSERVATION')
        self.finish('short_account', msg)
        self.assertFalse(self.stores['hadar'].load()['requests'])
        venue.stale = False
        self.assertEqual(self.cycle('hadar')['operation'], 'ENTRY')
        self.assertLess(venue.audit[0]['at_ms'], contract.moment_ms(msg['expires_at']))

    def test_unknown_reply_restart_and_duplicate_only_one_entry(self):
        msg = self.short()
        self.publish(msg)
        self.deliver('hadar')
        venue = self.venues['hadar']
        venue.lose_reply = True
        self.assertEqual(self.cycle('hadar')['status'], 'OUTCOME_UNKNOWN_RECONCILIATION_REQUIRED')
        ledger = self.stores['hadar'].load()
        entry = next(iter(ledger['requests'].values()))
        self.assertEqual(entry['phase'], 'OUTCOME_UNKNOWN')
        self.assertIsNone(entry['reply'])
        self.restart('hadar')
        self.fanout = self.open_fanout()
        raw = json.dumps(msg).encode()
        gateway = self.gateways['hadar']
        stamp = str(venue.now() // 1000)
        receipt = gateway.accept_authenticated(raw, {'X-Plan-Timestamp': stamp,
            'X-Plan-Signature': intake.signature(gateway.key, stamp, raw)})
        self.assertEqual(receipt['status'], 'DUPLICATE')
        self.assertEqual(self.cycle('hadar')['status'], 'OBSERVED_NO_ACTION')
        venue.t = contract.moment_ms(msg['expires_at']) + 1
        self.finish('hadar', msg)
        self.assertEqual(len(self.entries('hadar')), 1)
        self.assertLess(venue.audit[0]['at_ms'], contract.moment_ms(msg['expires_at']))

    def test_fresh_read_after_attempt_429_retries_only_certified_unsent(self):
        msg = self.short()
        self.publish(msg)
        self.deliver('hadar')
        self.venues['hadar'].failed_reads.add(2)
        self.assertEqual(self.cycle('hadar')['status'], 'CANCELED_BEFORE_TRANSPORT')
        request = next(iter(self.stores['hadar'].load()['requests'].values()))
        self.assertEqual(request['phase'], 'ABORTED_UNSENT')
        self.assertTrue(request['certified_unsent'])
        self.assertFalse(self.entries('hadar'))
        self.assertEqual(self.cycle('hadar')['operation'], 'ENTRY')
        self.assertEqual(len(self.entries('hadar')), 1)

    def test_expiry_during_final_read_never_sends_or_renews(self):
        msg = self.short()
        self.publish(msg)
        self.deliver('hadar')
        venue = self.venues['hadar']
        def expire(_context):
            if venue.reads == 2:
                venue.t = contract.moment_ms(msg['expires_at'])
        venue.after_read = expire
        self.assertEqual(self.cycle('hadar')['status'], 'CANCELED_BEFORE_TRANSPORT')
        self.assertEqual(self.publish(msg)['status'], 'DUPLICATE')
        self.restart('hadar')
        self.cycle('hadar')
        source = self.stores['hadar'].load()['sources'][msg['occurrence_id']]
        self.assertEqual(source['entry_permission'], 'RETIRED')
        self.assertEqual(source['terminal_reason'], 'ENTRY_WINDOW_EXPIRED')
        self.assertFalse(venue.audit)

    def test_rate_limit_and_db_locks_remain_account_scoped(self):
        msg = self.short()
        self.publish(msg)
        self.deliver(*ACCOUNT)
        hadar = self.stores['hadar']
        other = self.stores['short_account']
        self.assertNotEqual(hadar.lock, other.lock)
        self.assertNotEqual(hadar.schema, other.schema)
        with hadar.journal._transaction() as conn, ThreadPoolExecutor(1) as pool:
            conn.execute('SELECT pg_advisory_xact_lock(%s)', (hadar.lock,))
            self.assertEqual(pool.submit(self.cycle, 'short_account').result(timeout=8)['operation'], 'ENTRY')
        self.assertEqual(self.cycle('hadar')['operation'], 'ENTRY')
        with self.assertRaisesRegex(StateError, 'INVALID_SIMULATION_RECIPIENT_ROSTER'):
            other.initialize_account(recipient='short_account', roster={accounts.REHEARSAL_LONG}, not_before_ms=FENCE)

    def test_four_active_shorts_and_retired_candidates_remain_scoped(self):
        venue = self.venues['hadar']
        doge = maxpain_alert(approved_ms=BASE)
        doge.update(rule_id=contract.DOGE_PARTIAL_RULE, symbol='DOGE',
            entry='99', stop='98', take_profit='101.6', original_target='102',
            policy=dict(name='DOGE_PARTIAL_TAKE_75_H24_V1', entry_kind='LIMIT_AFTER_ALERT',
                source_price='HYPERLIQUID_DOGE_PERPETUAL_TRADE_1M', partial_fraction='0.75',
                hold_until=contract.iso_ms(BASE - 60_000 + 86_400_000),
                stop_policy='KEEP_ORIGINAL', partial_take_price='100.95'))
        doge['proof'].update(source_config_sha256=contract.DOGE_SOURCE_CONFIG_SHA256, episode_key='102')
        doge['occurrence_id'] = contract.occurrence_id(doge)
        for retired in [formula_alert('sol_g65', approved_ms=BASE),
                        self.short('ct009', 'paused'), contract.validate(doge)]:
            self.publish(retired)
            self.deliver('hadar')
            self.cycle('hadar')
        self.assertFalse(venue.requests)
        for msg in [formula_alert('r2732', approved_ms=DECISION + 60_000),
                    self.short(), hype_alert(reference=BASE)]:
            self.publish(msg)
            self.deliver('hadar')
            self.assertEqual(self.cycle('hadar')['operation'], 'ENTRY')
            self.finish('hadar', msg)
        self.assertEqual([r['proposal']['symbol'] for r in self.entries('hadar')], ['XRP', 'SOL', 'HYPE'])


    def test_same_wallet_holds_long_hype_and_short_sol_with_separate_protections(self):
        long, short = maxpain_alert(approved_ms=BASE), self.short()
        for msg in (long, short):
            self.publish(msg)
            self.deliver('hadar')
            self.assertEqual(self.cycle('hadar')['operation'], 'ENTRY')
            self.finish('hadar', msg)
        saved = self.stores['hadar'].load()
        self.assertEqual({(trade['side'], trade['phase'], trade['account'])
                          for trade in saved['trades'].values()},
                         {('LONG', 'OPEN', ACCOUNT['hadar']), ('SHORT', 'OPEN', ACCOUNT['hadar'])})

    def test_minimum_rounded_quantity_stops_before_order_reservation(self):
        msg = self.short()
        msg.update(entry='1000', stop='1010', take_profit='980')
        msg['proof']['reference_price'] = '1000'
        msg['occurrence_id'] = contract.occurrence_id(msg)
        self.publish(contract.validate(msg))
        self.deliver('hadar')
        venue = self.venues['hadar']
        def change_precision(context):
            next(asset for asset in context['metadata']['universe'] if asset['name'] == 'SOL')['szDecimals'] = 0
        venue.after_read = change_precision
        self.cycle('hadar')
        saved = self.stores['hadar'].load()
        self.assertFalse(saved['requests'])
        self.assertEqual(saved['entry_blocked'][msg['occurrence_id']], 'BELOW_VENUE_MINIMUM_NOTIONAL')
        self.assertFalse(venue.requests)

    def test_manual_order_arriving_between_reads_blocks_the_same_coin(self):
        msg = self.short()
        self.publish(msg)
        self.deliver('hadar')
        venue = self.venues['hadar']
        def manual_after_decision_basis(_context):
            if venue.reads == 1:
                venue.manual('SOL', position=False)
        venue.after_read = manual_after_decision_basis
        self.assertEqual(self.cycle('hadar')['status'], 'CANCELED_BEFORE_TRANSPORT')
        request = next(iter(self.stores['hadar'].load()['requests'].values()))
        self.assertEqual(request['unsent_reason'], 'MANUAL_OR_UNATTRIBUTED_MARKET_ACTIVITY')
        self.assertTrue(request['certified_unsent'])
        self.assertEqual(venue.orders['9001']['view']['status'], 'OPEN')
        self.assertFalse(venue.audit)

    def test_two_scoped_workers_cannot_send_the_same_occurrence(self):
        msg = self.short()
        self.publish(msg)
        self.deliver('hadar')
        venue = self.venues['hadar']
        barrier = Barrier(2)
        original_collect = venue.collect
        def collect(state):
            observation = original_collect(state)
            if not state['requests']:
                barrier.wait(timeout=8)
            return observation
        second = runtime.IsolatedExecutionRuntime(self.open_store('hadar'), venue, mode=runtime.MODE)
        first = self.gateways['hadar'].runtime
        def run(worker):
            try:
                return worker.run_once()['status']
            except runtime.RuntimeError as exc:
                if str(exc) != 'CONCURRENT_OBSERVATION_RELOAD_REQUIRED':
                    raise
                return str(exc)
        with patch.object(venue, 'collect', side_effect=collect), ThreadPoolExecutor(2) as pool:
            outcomes = list(pool.map(run, [first, second]))
        self.assertCountEqual(outcomes, ['SOFTWARE_ATTEMPT_RECORDED_AWAITING_OBSERVATION',
                                        'CONCURRENT_OBSERVATION_RELOAD_REQUIRED'])
        self.assertEqual(len(self.entries('hadar')), 1)
        self.assertEqual(len(self.stores['hadar'].load()['requests']), 1)


    def test_external_fill_in_bot_coin_quarantines_that_lane_only(self):
        sol = self.short()
        xrp = self.short('xrp_liquidity_inverse', 'after-manual-fill')
        venue = self.venues['hadar']
        self.publish(sol)
        self.deliver('hadar')
        self.assertEqual(self.cycle('hadar')['operation'], 'ENTRY')
        entry_oid = venue.oid('ENTRY')
        venue.fill(entry_oid, venue.orders[entry_oid]['view']['wire_order']['s'])
        oid = venue.manual('SOL', position=True)
        self.publish(xrp)
        self.deliver('hadar')
        self.assertEqual(self.cycle('hadar')['operation'], 'ENTRY')
        self.finish('hadar', xrp)
        self.assertEqual(venue.orders[oid]['view']['status'], 'FILLED')
        self.assertEqual([request['proposal']['leg'] for request in venue.requests
                          if request['proposal']['symbol'] == 'SOL'], ['ENTRY'])
        self.assertEqual(set(self.stores['hadar'].load()['simulation_market_blocks'].values()),
                         {'MANUAL_OR_UNATTRIBUTED_MARKET_ACTIVITY'})
