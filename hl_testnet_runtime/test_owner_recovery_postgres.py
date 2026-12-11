"""Yoav's startup scheduler, real PostgreSQL lock and durable order recovery."""
from decimal import Decimal
import time
import unittest
from unittest.mock import Mock

import approved_alert_contract as contract
import psycopg
from . import experimental_live_startup as startup
from . import test_recovery_isolation_postgres as fixtures
from . import test_xrp_sol_dispatch_isolation as safety_fixtures
from .experimental_execution_runtime import _source_active
from .experimental_live_provider import LiveEvidenceProvider
from .experimental_runtime_owner import LOCK, OwnerError, ProcessLease
from .postgres_journal import JournalError


@unittest.skipUnless(fixtures.CI, 'Requires disposable loopback PostgreSQL')
class OwnerRecoveryPostgresTests(unittest.TestCase):
    setUp = fixtures.RecoveryIsolationPostgresTests.setUp
    signal = fixtures.RecoveryIsolationPostgresTests.signal
    tick = fixtures.RecoveryIsolationPostgresTests.tick
    real_safety = safety_fixtures.XrpSolDispatchIsolationTests.real_safety

    def wait_for(self, predicate):
        deadline = time.monotonic() + 8
        while not predicate():
            if time.monotonic() >= deadline:
                self.fail('The startup scheduler did not reach the expected ownership state')
            time.sleep(.02)

    def test_reacquires_after_database_outage_and_reconciles_lost_stop_reply(self):
        fx = self.fx
        journal = fx.store.journal
        env = {'RENDER_SERVICE_ID': 'srv-dakptbh594qs7395460g',
               'HL_TESTNET_EXPERIMENTAL_PREDECESSOR_RETIRED_RELEASE': fx.release['release_id']}
        services = []

        def compose(_env):
            if services:
                fx.provider = LiveEvidenceProvider(fx.env, legacy_store=self.legacy,
                    experimental_store=fx.store, price_evidence=fx.provider.prices, budget=fx.budget,
                    clock=fx.oracle.now, info_reader=fx.raw, public_reader=fx.raw,
                    lookup_reader=fx.raw.lookup, safety_provider=None)
                fx.reconnect()
            self.real_safety()
            # This fixture represents a completed legacy handover. Other
            # suites can leave unrelated legacy rows in the same CI database.
            self.legacy.for_account = Mock(return_value=[])
            self.legacy.entry_blocker = Mock(return_value=None)
            service = fx.service
            service.feed, service.supervisor = self.feed, self.supervisor
            # Drive the primary ticks explicitly to control fill and expiry
            # timing. The coordinator and protection supervisor run on threads.
            service.start = Mock(return_value=True)
            services.append(service)
            return service

        fx.store.mutate(lambda state: state.update({startup.RECEIPT: dict(
            schema=startup.RECEIPT, release_id=fx.release['release_id'],
            routes=state['routes'], not_before_ms=state['not_before_ms'],
            flat_verified_at_ms=fx.oracle.now(),
            legacy_fingerprint=startup._legacy_fingerprint_rows(
                {account: [] for account in state['routes'].values()}))}))
        old_lease = ProcessLease.for_ci(journal)
        legacy = Mock()
        coordinator = startup.HandoverCoordinator(env, service_factory=compose,
            legacy_owner=legacy, owner_lease=old_lease)
        self.addCleanup(coordinator.stop)
        coordinator.start()
        self.wait_for(lambda: coordinator.health()['running'])
        contender = ProcessLease.for_ci(journal)
        self.addCleanup(contender.release)
        with self.assertRaisesRegex(OwnerError, 'ALREADY_HELD'):
            contender.acquire()

        entry = self.signal('sol_sff1361')
        fx.seed(entry)
        self.assertEqual(self.tick()['operation'], 'ENTRY')
        entry_oid = fx.oracle.oid('ENTRY')
        filled = fx.oracle.orders[entry_oid]['view']['wire_order']['s']
        fx.oracle.fill(entry_oid, filled, entry['entry'])
        fx.fail_reply = True
        self.assertEqual(self.tick(1000)['status'], 'OUTCOME_UNKNOWN_RECONCILIATION_REQUIRED')
        stop_oid = fx.oracle.oid('STOP')
        expired = self.signal('xrp_liquidity_inverse',
            approved_ms=fx.oracle.now() - contract.LEASE_MS + 1000)
        fx.seed(expired)
        self.assertTrue(_source_active(fx.store.load()['sources'][expired['occurrence_id']], fx.oracle.now()))
        fx.oracle.t = contract.moment_ms(expired['expires_at']) + 1

        maintenance_db = psycopg.conninfo.make_conninfo(fixtures.CI, dbname='postgres', sslmode='disable')
        with psycopg.connect(maintenance_db, autocommit=True) as admin:
            admin.execute('ALTER DATABASE hl_journal_ci ALLOW_CONNECTIONS false')
            try:
                self.assertEqual(admin.execute('SELECT pg_terminate_backend(%s, 5000)',
                    (old_lease._backend_pid,)).fetchone(), (True,))
                with self.assertRaisesRegex(JournalError, 'PERSISTENCE_UNAVAILABLE_NO_SEND'):
                    self.tick()
                self.wait_for(lambda: coordinator.owner_lease is not old_lease
                    and coordinator.owner_lease.health()['status'] == 'LOST')
                self.assertFalse(coordinator.health()['new_entries_enabled'])
                self.assertEqual(len(fx.http), 2)
            finally:
                admin.execute('ALTER DATABASE hl_journal_ci ALLOW_CONNECTIONS true')
            database_ready = time.monotonic()
            self.wait_for(lambda: coordinator.health()['running'])
            reacquired = time.monotonic()
            self.assertEqual(admin.execute("SELECT count(*) FROM pg_locks WHERE locktype='advisory' "
                "AND classid=0 AND objid=%s AND objsubid=1 AND granted", (LOCK,)).fetchone(), (1,))

        self.assertEqual(len(services), 2)
        self.assertTrue(services[0].stopped())
        self.assertIsNone(fx.provider._last)
        legacy.start.assert_not_called()
        with self.assertRaisesRegex(OwnerError, 'REACQUIRE_REFUSED'):
            old_lease.acquire()
        with self.assertRaisesRegex(OwnerError, 'ALREADY_HELD'):
            contender.acquire()

        first_fresh_read = len(fx.raw.calls)
        ticks = [self.tick(1000)['status'] for _ in range(5)]
        state = fx.store.load()
        original_cloid = fx.oracle.orders[stop_oid]['view']['cloid']
        self.assertIn(('lookup', self.account, original_cloid), fx.raw.calls[first_fresh_read:])
        self.assertIn(('clearinghouseState', self.account, None), fx.raw.calls[first_fresh_read:])
        self.assertTrue(any(call[0] == 'userFillsByTime' and call[1] == self.account
                            for call in fx.raw.calls[first_fresh_read:]))
        trade = state['trades'][entry['occurrence_id']]
        self.assertEqual([r['proposal']['leg'] for r in fx.oracle.requests],
                         ['ENTRY', 'STOP', 'TAKE_PROFIT'],
                         (ticks, trade['phase'], state['blocked_lanes'],
                          [(row['proposal']['leg'], row['phase'], row.get('unsent_reason'))
                           for row in state['requests'].values()]))
        self.assertEqual(len(fx.http), 3)
        self.assertNotIn(expired['occurrence_id'], state['trades'])
        self.assertEqual(trade['order_legs'][entry_oid], 'ENTRY')
        self.assertEqual({fill['order_id'] for fill in trade['entry_fills'].values()}, {entry_oid})
        for leg in ('STOP', 'TAKE_PROFIT'):
            oid = fx.oracle.oid(leg)
            self.assertEqual(trade['order_legs'][oid], leg)
            order = fx.raw.status(oid)['order']
            self.assertEqual(order['status'], 'open')
            self.assertTrue(order['order']['reduceOnly'])
            self.assertEqual(Decimal(order['order']['sz']), Decimal(filled))
        print(f'OWNER_RECOVERY lock_after_database_return={reacquired-database_ready:.3f}s '
              f'confirmed_protection_after_database_return={time.monotonic()-database_ready:.3f}s')
