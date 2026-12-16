"""Account-bound PostgreSQL identity for the Hadar release candidate."""
import re
import threading
from urllib.parse import unquote, urlsplit

from . import card_lifecycle as life
from .experimental_account_simulation import ACTIVE_SHORTS, HADAR, account_policy
from .experimental_execution_state import PostgresExecutionState, StateError, checked
from .postgres_journal import PostgresJournal, STAGING_HOST

DB_ENV = 'HADAR_EXECUTION_DATABASE_URL'
SCHEMA = 'hl_hadar_ready_v1'


class HadarJournal(PostgresJournal):
    """A direct TLS connection to a separate Frankfurt Render database."""
    def __init__(self, dsn):
        try:
            u = urlsplit(dsn)
            db = u.path[1:]
            if (u.scheme not in ('postgresql', 'postgres') or u.query or u.fragment
                    or not re.fullmatch(r'hl_hadar_[a-z0-9_]{1,36}', db)
                    or not re.fullmatch(r'dpg-[a-z0-9]+-a', u.hostname or '')
                    or u.hostname == STAGING_HOST or u.port not in (None, 5432)
                    or not u.username or not u.password):
                raise ValueError()
            self._parameters = dict(host=u.hostname, port=5432, dbname=db,
                user=unquote(u.username), password=unquote(u.password), sslmode='require')
        except (ValueError, TypeError, AttributeError):
            raise StateError('DEDICATED_HADAR_DATABASE_REQUIRED') from None
        self._ci = False
        self._connection_scope = threading.local()


class HadarReadinessState(PostgresExecutionState):
    """Dedicated readiness records using the tested per-account state format."""
    roster = ACTIVE_SHORTS
    def __init__(self, journal, account, not_before_ms):
        if type(journal) is not HadarJournal:
            raise StateError('DEDICATED_HADAR_DATABASE_REQUIRED')
        self._bind(journal, account, not_before_ms)

    @classmethod
    def for_ci(cls, journal, account, not_before_ms):
        from .experimental_execution_state import require_ci_journal
        require_ci_journal(journal)
        self = cls.__new__(cls)
        self._bind(journal, account, not_before_ms)
        return self

    def _bind(self, journal, account, not_before_ms):
        self.journal = journal
        self.account = life.address(account)
        self.not_before_ms = life.moment(not_before_ms)
        self.policy = account_policy(HADAR, self.roster)
        self.routes = dict(long_account=self.account, short_account=self.account)

    def initialize_readiness(self):
        self.initialize_account(recipient=HADAR, roster=self.roster, not_before_ms=self.not_before_ms)
        self.initialize_history()
        def save_allocations(state):
            state.setdefault('readiness_allocations', {
                rule: dict(allocation_usd='100', maximum_planned_risk_usd='5')
                for _, rule, _, _ in self.roster})
        self.mutate(save_allocations)

    def _checked(self, raw, checksum):
        state = checked(raw, checksum, domain=self.domain)
        if (state['routes'] != self.routes or state['not_before_ms'] != self.not_before_ms
                or state.get('account_policy') != self.policy):
            raise StateError('HADAR_JOURNAL_IDENTITY_CHANGED')
        return state

    schema = SCHEMA
    lock = 1729048491


class HadarTradingState(HadarReadinessState):
    """Separate journal identity and cutover fence for actual exchange requests."""
    domain = 'mainnet'
    schema = 'hl_hadar_execution_v1'
    lock = 1729048492

    def discover_closed_trades(self):
        from . import hadar_compounding as compounding
        from .experimental_execution_archive import _checked

        with self._history_transaction() as (db, state, save):
            ledger = state.setdefault(compounding.LEDGER, dict(
                ready=False, cursor='', backfill_pending={}, backfill_receipts={},
                portfolios={row[1]: dict(balance_usd=state['account_policy']['allocation_usd'], revision=0)
                            for row in state['account_policy']['roster']}))
            if ledger['ready']:
                return
            table = db.table('history')
            rows = db.execute(f'SELECT occurrence_id,value,checksum FROM {table} '
                              'WHERE occurrence_id>? ORDER BY occurrence_id LIMIT 32',
                              (ledger['cursor'],)).fetchall()
            for cid, value, checksum in rows:
                trade = _checked(value, checksum)['trade']
                if trade and compounding.tracked(state, trade):
                    keys = ('cid', 'account', 'symbol', 'side', 'phase', 'entry_fills', 'exit_fills',
                            'manual_closure', 'manual_closure_snapshot')
                    ledger['backfill_pending'][cid] = {
                        **{key: trade[key] for key in keys if key in trade},
                        'source': {'rule_id': trade['source']['rule_id']}}
                ledger['cursor'] = cid
            ledger['ready'] = len(rows) < 32
            save()
