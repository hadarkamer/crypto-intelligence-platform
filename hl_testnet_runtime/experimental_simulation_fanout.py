"""Durable fan-out for the existing signed approved-alert feed in rehearsal."""
import approved_alert_contract as contract

from . import card_lifecycle as life, experimental_plan_intake as intake
from .experimental_execution_gateway import IsolatedGateway
from .experimental_execution_state import StateError, require_ci_journal
from .experimental_plan_store import encoded, reduce_source

SCHEMA = 'hl_simulation_source_v1'


class SimulationFanout:
    """A source acknowledgement means all recipient copies were committed."""
    def __init__(self, journal, *, source_key, gateways, clock, not_before_ms):
        if not isinstance(source_key, str) or not intake.HEX.fullmatch(source_key):
            raise StateError('EXPLICIT_ISOLATED_SOURCE_REQUIRED')
        require_ci_journal(journal)
        self.journal = journal
        self.source_key = source_key
        self.clock = clock
        self.not_before_ms = life.moment(not_before_ms)
        self.gateways = {}
        roles = set()
        for gateway in gateways:
            if type(gateway) is not IsolatedGateway:
                raise StateError('EXACT_ACCOUNT_SCOPED_GATEWAY_REQUIRED')
            store = gateway.runtime.store
            state = store.load()
            account = getattr(store, 'account', None)
            recipient = state.get('account_policy', {}).get('recipient')
            if (not account or recipient is None or account in self.gateways or recipient in roles
                    or state['not_before_ms'] != self.not_before_ms):
                raise StateError('EXACT_ACCOUNT_SCOPED_GATEWAY_REQUIRED')
            self.gateways[account] = gateway
            roles.add(recipient)
        if roles != {'hadar', 'short_account', 'long_account'}:
            raise StateError('EXACT_SIMULATION_RECIPIENTS_REQUIRED')

    def initialize(self):
        """Explicit setup on the disposable source journal."""
        with self.journal._transaction() as conn:
            self.journal._ready(conn)
            conn.execute(f'CREATE SCHEMA IF NOT EXISTS {SCHEMA}')
            conn.execute(f'CREATE TABLE IF NOT EXISTS {SCHEMA}.scope '
                         '(singleton boolean PRIMARY KEY CHECK(singleton), accounts jsonb NOT NULL, fence bigint NOT NULL)')
            conn.execute(f'CREATE TABLE IF NOT EXISTS {SCHEMA}.source '
                         '(occurrence text PRIMARY KEY, record jsonb NOT NULL)')
            conn.execute(f'CREATE TABLE IF NOT EXISTS {SCHEMA}.delivery '
                         '(account text NOT NULL, occurrence text NOT NULL REFERENCES '
                         f'{SCHEMA}.source, revision integer NOT NULL, message jsonb NOT NULL, receipt jsonb, '
                         'PRIMARY KEY (account, occurrence, revision))')
            conn.execute(f'INSERT INTO {SCHEMA}.scope VALUES(true,%s::jsonb,%s) ON CONFLICT DO NOTHING',
                         (encoded(sorted(self.gateways)), self.not_before_ms))
            self._check_scope(conn)
            conn.execute(f'REVOKE ALL ON SCHEMA {SCHEMA} FROM PUBLIC')

    def _check_scope(self, conn):
        row = conn.execute(f'SELECT accounts,fence FROM {SCHEMA}.scope WHERE singleton').fetchone()
        if row != (sorted(self.gateways), self.not_before_ms):
            raise StateError('SIMULATION_SOURCE_RECIPIENTS_CHANGED')

    def accept_authenticated(self, raw, headers, *, path=intake.PATH, method='POST'):
        now = self.clock()
        if (path != intake.PATH or method != 'POST' or
                not intake.authenticate(self.source_key, headers.get('X-Plan-Timestamp'),
                                        headers.get('X-Plan-Signature'), raw, now / 1000)):
            raise StateError('EXPERIMENTAL_GATEWAY_AUTHENTICATION_REQUIRED')
        return intake.accept(raw, self, now=contract.iso_ms(now),
                             not_before=contract.iso_ms(self.not_before_ms))

    def ingest(self, message, *, now, not_before):
        if (contract.moment_ms(not_before) != self.not_before_ms
                or not contract.is_approved(message)):
            raise StateError('SIMULATION_APPROVED_ALERT_REQUIRED')
        occurrence = message['occurrence_id']
        with self.journal._transaction() as conn:
            self._check_scope(conn)
            # Serializes only duplicate/cancel deliveries for this occurrence.
            lock = int(life.digest(['isolated_source', occurrence])[:15], 16)
            conn.execute('SELECT pg_advisory_xact_lock(%s)', (lock,))
            row = conn.execute(f'SELECT record FROM {SCHEMA}.source WHERE occurrence=%s',
                               (occurrence,)).fetchone()
            record, changed = reduce_source(row[0] if row else None, message,
                now=now, not_before=not_before, domain='software')
            if changed:
                conn.execute(f'INSERT INTO {SCHEMA}.source VALUES(%s,%s::jsonb) ON CONFLICT (occurrence) '
                             'DO UPDATE SET record=EXCLUDED.record', (occurrence, encoded(record)))
                for account in self.gateways:
                    conn.execute(f'INSERT INTO {SCHEMA}.delivery (account,occurrence,revision,message) '
                                 'VALUES(%s,%s,%s,%s::jsonb)',
                                 (account, occurrence, record['revision'], encoded(message)))
        return dict(occurrence_id=occurrence, revision=record['revision'], record_only=True,
                    status='RECORDED' if changed else 'DUPLICATE',
                    entry_permission=record['entry_permission'])

    def deliver_one(self, account):
        """A failed receiver leaves only its own copy pending for the next cycle."""
        gateway = self.gateways[account]
        with self.journal._transaction() as conn:
            self._check_scope(conn)
            row = conn.execute(f'SELECT occurrence,revision,message FROM {SCHEMA}.delivery '
                'WHERE account=%s AND receipt IS NULL '
                "ORDER BY (message->>'kind' = 'CANCEL') DESC, message->>'approved_at', occurrence LIMIT 1",
                (account,)).fetchone()
        if row is None:
            return None
        occurrence, revision, message = row
        raw = encoded(message).encode()
        stamp = str(gateway.runtime.venue.now() // 1000)
        receipt = gateway.accept_authenticated(raw, {'X-Plan-Timestamp': stamp,
            'X-Plan-Signature': intake.signature(gateway.key, stamp, raw)})
        if (receipt['occurrence_id'] != occurrence or receipt['record_only'] is not True
                or receipt['status'] not in ('RECORDED', 'DUPLICATE')):
            raise StateError('SIMULATION_RECIPIENT_NOT_ACKNOWLEDGED')
        with self.journal._transaction() as conn:
            conn.execute(f'UPDATE {SCHEMA}.delivery SET receipt=%s::jsonb '
                         'WHERE account=%s AND occurrence=%s AND revision=%s AND receipt IS NULL',
                         (encoded(receipt), account, occurrence, revision))
        return receipt
