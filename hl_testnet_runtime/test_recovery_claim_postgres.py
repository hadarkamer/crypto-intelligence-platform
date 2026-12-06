"""Recovery claims through the real manager, with PostgreSQL and fake transports."""
from concurrent.futures import ThreadPoolExecutor
from io import BytesIO
import json
import os
import threading
import unittest
from unittest.mock import Mock, patch

import approved_alert_contract as contract
from . import position_recovery_http as recovery_http
from . import test_experimental_live_state as state_fixtures
from . import test_recovery_isolation_postgres as fixtures
from . import test_xrp_sol_dispatch_isolation as dispatch_fixtures
from .experimental_live_state import PG_SCHEMA, TestnetExecutionState
from .postgres_journal import PostgresJournal


class LockedClaimTransactionTests(unittest.TestCase):
    def test_unchanged_transition_checks_locked_row_without_update(self):
        journal = PostgresJournal.for_ci('postgresql://fixture:unused@127.0.0.1:5432/hl_journal_ci')
        store = TestnetExecutionState.for_ci(journal)
        conn = state_fixtures.Connection()
        with patch.object(journal, '_connect', return_value=conn):
            result = store.mutate(lambda _: {'status': 'EMPTY'}, skip_unchanged=True)
        self.assertEqual(result, {'status': 'EMPTY'})
        self.assertEqual(conn.value['revision'], 0)
        queries = [query for query, _ in conn.queries]
        locked = next(i for i, query in enumerate(queries) if query.startswith('SELECT pg_advisory_xact_lock'))
        observed = next(i for i, query in enumerate(queries) if query.endswith('FOR UPDATE'))
        self.assertLess(locked, observed)
        self.assertFalse(any(query.startswith('UPDATE ') for query in queries))


@unittest.skipUnless(fixtures.CI, 'Requires disposable loopback PostgreSQL')
class RecoveryClaimTests(unittest.TestCase):
    setUp = fixtures.RecoveryIsolationPostgresTests.setUp
    tick = fixtures.RecoveryIsolationPostgresTests.tick
    signal = fixtures.RecoveryIsolationPostgresTests.signal
    real_safety = dispatch_fixtures.XrpSolDispatchIsolationTests.real_safety

    environment = {
        'POSITION_RECOVERY_API_SECRET': 'a' * 64,
        'POSITION_RECOVERY_USER_IDS': '7',
        'POSITION_RECOVERY_CHAT_ID': '7',
    }

    def request(self, **command):
        raw = json.dumps(command).encode()
        stamp = str(self.fx.oracle.now() // 1000)
        status = []
        environ = {
            'PATH_INFO': recovery_http.PATH,
            'REQUEST_METHOD': 'POST',
            'CONTENT_TYPE': 'application/json',
            'CONTENT_LENGTH': str(len(raw)),
            'HTTP_X_RECOVERY_TIMESTAMP': stamp,
            'HTTP_X_RECOVERY_SIGNATURE': recovery_http.signature(
                self.environment['POSITION_RECOVERY_API_SECRET'], stamp, raw),
            'wsgi.input': BytesIO(raw),
        }
        result = self.fx.service.application(environ, lambda code, _: status.append(code))
        self.assertEqual(status, ['200 OK'])
        return json.loads(result[0])

    def row_version(self):
        with self.fx.store.journal._transaction() as conn:
            return conn.execute(
                f"SELECT value->>'revision', xmin::text FROM {PG_SCHEMA}.state WHERE singleton"
            ).fetchone()

    def queue_notice(self):
        now = self.fx.oracle.now()
        notice = dict(id='fixture-notice', revision=1, delivery='PENDING', attempts=0,
                      message_id=None, retry_at_ms=now, result={'phase': 'ENTRY_REFUSED'})
        row = dict(event_id='fixture-notice', symbol='XRP', role='short_account',
                   phase='ENTRY_REFUSED', notices=[notice])
        self.fx.store.mutate(lambda state: state.update(position_recovery_entry_notices={'fixture': row}))

    def notice(self):
        return self.fx.store.load()['position_recovery_entry_notices']['fixture']['notices'][0]

    def test_empty_claim_does_not_write_state(self):
        with patch.dict(os.environ, self.environment):
            before = self.row_version()
            self.assertEqual(self.request(op='claim'), {'status': 'EMPTY'})
            after = self.row_version()
        print('EMPTY_CLAIM', 'writes=', int(before[1] != after[1]),
              'revision_delta=', int(after[0]) - int(before[0]))
        self.assertEqual(after, before)

    def test_empty_claim_persists_timed_out_delivery(self):
        self.queue_notice()
        with patch.dict(os.environ, self.environment):
            self.assertEqual(self.request(op='claim')['status'], 'CLAIMED')
            self.fx.oracle.t += 60000
            before = self.row_version()
            self.assertEqual(self.request(op='claim'), {'status': 'EMPTY'})
            after = self.row_version()
            self.assertEqual(int(after[0]), int(before[0]) + 1)
            self.assertNotEqual(after[1], before[1])
            self.fx.store = TestnetExecutionState.for_ci(PostgresJournal.for_ci(fixtures.CI))
            self.fx.reconnect()
            self.assertEqual(self.notice()['delivery'], 'UNKNOWN')
            self.assertEqual(self.request(op='claim'), {'status': 'EMPTY'})
            self.assertEqual(self.notice()['attempts'], 1)

    def test_two_claims_start_one_telegram_delivery_and_ack_survives_restart(self):
        self.queue_notice()
        telegram_send = Mock(return_value=31)
        barrier = threading.Barrier(2)

        def poll(_):
            barrier.wait(timeout=5)
            return self.request(op='claim')

        with patch.dict(os.environ, self.environment):
            before = self.row_version()
            with ThreadPoolExecutor(2) as pool:
                results = list(pool.map(poll, range(2)))
            self.assertCountEqual([result['status'] for result in results], ['EMPTY', 'CLAIMED'])
            after = self.row_version()
            claimed = next(result for result in results if result['status'] == 'CLAIMED')
            message_id = telegram_send(claimed)
            ack = {key: claimed[key] for key in ('id', 'claim', 'revision')}
            self.assertEqual(self.request(op='ack', status='SENT', message_id=message_id, **ack),
                             {'status': 'RECORDED'})
            self.fx.store = TestnetExecutionState.for_ci(PostgresJournal.for_ci(fixtures.CI))
            self.fx.reconnect()
            self.assertEqual(self.request(op='claim'), {'status': 'EMPTY'})
        telegram_send.assert_called_once_with(claimed)
        self.assertEqual(self.notice()['delivery'], 'SENT')
        self.assertEqual(self.notice()['message_id'], 31)
        self.assertEqual(self.notice()['attempts'], 1)
        self.assertEqual(int(after[0]) - int(before[0]), 1)

    def test_empty_claim_during_collection_keeps_entry_eligible(self):
        self.real_safety()
        msg = self.signal('sol_sff1361')
        self.fx.seed(msg)
        collect = self.fx.provider.collect
        writes = []

        def collect_and_poll(*args, **kwargs):
            observation = collect(*args, **kwargs)
            before = self.row_version()
            self.assertEqual(self.request(op='claim'), {'status': 'EMPTY'})
            writes.append(int(before[1] != self.row_version()[1]))
            return observation

        with patch.dict(os.environ, self.environment):
            with patch.object(self.fx.provider, 'collect', side_effect=collect_and_poll):
                try:
                    result = self.tick()
                finally:
                    print('ENTRY_WITH_EMPTY_CLAIM', 'writes=', sum(writes),
                          'stops=', int(self.fx.service.last_cycle_error_code is not None),
                          'orders=', len(self.fx.http))
        self.assertEqual(result.get('operation'), 'ENTRY')
        self.assertEqual(writes, [0])
        self.assertEqual(len(self.fx.http), 1)
        attempt = self.fx.oracle.requests[0]
        self.assertLess(attempt['attempt_at_ms'], contract.moment_ms(msg['expires_at']))
        oid = self.fx.oracle.oid('ENTRY')
        order = self.fx.oracle.orders[oid]['view']['wire_order']
        self.fx.oracle.fill(oid, order['s'], order['p'])
        for _ in range(4):
            self.tick(1000)
        self.assertEqual([request['proposal']['leg'] for request in self.fx.oracle.requests],
                         ['ENTRY', 'STOP', 'TAKE_PROFIT'])

    def test_claim_that_changes_state_still_requires_fresh_collection(self):
        self.real_safety()
        self.queue_notice()
        msg = self.signal('sol_sff1361')
        self.fx.seed(msg)
        collect = self.fx.provider.collect

        def collect_and_claim(*args, **kwargs):
            observation = collect(*args, **kwargs)
            self.assertEqual(self.request(op='claim')['status'], 'CLAIMED')
            return observation

        with patch.dict(os.environ, self.environment):
            with patch.object(self.fx.provider, 'collect', side_effect=collect_and_claim):
                with self.assertRaisesRegex(ValueError, 'CONCURRENT_OBSERVATION_RELOAD_REQUIRED'):
                    self.tick()
        self.assertEqual(self.notice()['delivery'], 'SENDING')
        self.assertEqual(self.fx.http, [])
        reads = len(self.read_metrics)
        self.assertEqual(self.tick(5000).get('operation'), 'ENTRY')
        self.assertGreater(len(self.read_metrics), reads)
        self.assertEqual(len(self.fx.http), 1)
        self.assertLess(self.fx.oracle.requests[0]['attempt_at_ms'], contract.moment_ms(msg['expires_at']))
