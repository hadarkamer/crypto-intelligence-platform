"""Durable *isolated* experimental worker state; never a live order journal.

One aggregate transaction serializes source cancellation, cross-occurrence
admission and uncertain attempts across both accounts. No callback may perform
external I/O. SQLite is an actual process-safe local backend, not a SQL mock.
A separate loopback-only PostgreSQL backend exercises the identical transitions.
Neither backend can be selected by any existing startup or environment variable.
"""
from contextlib import closing
from copy import deepcopy
import json
import os
from pathlib import Path
import sqlite3

from . import card_lifecycle as life
from .postgres_journal import JournalError
from .experimental_execution_archive import HistoryMixin

VERSION = 'experimental-isolated-execution-state-v1'
PG_SCHEMA = 'hl_experimental_isolated_worker_v1'
PG_LOCK = 1729048361
MAX_STATE_BYTES = 16*1024*1024


class StateError(JournalError):
    """Preserve fixed domain rejections through the journal rollback boundary.

    Unexpected SQL, connection and commit failures still use the journal's
    generic persistence error and can never release an attempted request.
    """


def initial(routes, not_before_ms):
    life.moment(not_before_ms)
    accounts = {r: life.address(routes[r]['account']) for r in ('long_account', 'short_account')}
    if len(set(accounts.values())) != 2:
        raise StateError('INDEPENDENT_SOFTWARE_ACCOUNTS_REQUIRED')
    return dict(version=VERSION, domain='software', revision=0, not_before_ms=not_before_ms,
                routes=accounts, sources={}, trades={}, requests={}, snapshots={}, budget=[], events=[])


def checked(raw, checksum, *, domain='software'):
    value = json.loads(raw) if isinstance(raw, str) else raw
    if (life.digest(value) != checksum or value.get('version') != VERSION
            or value.get('domain') != domain):
        raise StateError('ISOLATED_STATE_INTEGRITY_FAILURE')
    return deepcopy(value)


def encode(value):
    result = life.encoded(value)
    if len(result.encode()) > MAX_STATE_BYTES:
        raise StateError('ISOLATED_STATE_CAPACITY_REVIEW_REQUIRED')
    return result


class ExecutionState(HistoryMixin):
    domain = 'software'

    def __init__(self, path):
        self.path = Path(path).absolute()
        if (not self.path.name.endswith('.isolated-experimental.sqlite3')
                or self.path.is_symlink() or not self.path.parent.is_dir()):
            raise StateError('EXPLICIT_ISOLATED_SQLITE_PATH_REQUIRED')

    def _connect(self):
        conn = sqlite3.connect(str(self.path), timeout=10, isolation_level=None)
        conn.execute('PRAGMA busy_timeout=10000')
        conn.execute('PRAGMA synchronous=FULL')
        return conn

    def initialize(self, routes, *, not_before_ms):
        expected = initial(routes, not_before_ms)
        with closing(self._connect()) as conn:
            conn.execute('BEGIN IMMEDIATE')
            conn.execute('CREATE TABLE IF NOT EXISTS experimental_state (singleton INTEGER PRIMARY KEY CHECK(singleton=1), value TEXT NOT NULL, checksum TEXT NOT NULL)')
            row = conn.execute('SELECT value,checksum FROM experimental_state WHERE singleton=1').fetchone()
            if row is None:
                conn.execute('INSERT INTO experimental_state VALUES(1,?,?)', (encode(expected), life.digest(expected)))
            else:
                actual = checked(*row)
                if actual['routes'] != expected['routes'] or actual['not_before_ms'] != not_before_ms:
                    raise StateError('ISOLATED_ROUTE_OR_ACTIVATION_CHANGED')
            conn.commit()
        os.chmod(self.path, 0o600)

    def load(self):
        with closing(self._connect()) as conn:
            row = conn.execute('SELECT value,checksum FROM experimental_state WHERE singleton=1').fetchone()
            if row is None:
                raise StateError('EXPLICIT_ISOLATED_INITIALIZATION_REQUIRED')
            return checked(*row)

    def mutate(self, transition):
        conn = self._connect()
        try:
            conn.execute('BEGIN IMMEDIATE')
            row = conn.execute('SELECT value,checksum FROM experimental_state WHERE singleton=1').fetchone()
            if row is None:
                raise StateError('EXPLICIT_ISOLATED_INITIALIZATION_REQUIRED')
            value = checked(*row)
            result = transition(value)
            value['revision'] += 1
            conn.execute('UPDATE experimental_state SET value=?,checksum=? WHERE singleton=1', (encode(value), life.digest(value)))
            conn.commit()
            # A failed/unknown COMMIT acknowledgment must escape without result.
            return deepcopy(result)
        except BaseException:
            conn.rollback()
            raise
        finally:
            conn.close()


def require_ci_journal(journal):
    from .postgres_journal import PostgresJournal
    if type(journal) is not PostgresJournal or journal._ci is not True:
        raise StateError('LOOPBACK_CI_POSTGRES_REQUIRED')
    params = journal._parameters
    if (params.get('host') not in ('127.0.0.1', 'localhost')
            or params.get('dbname') != 'hl_journal_ci' or params.get('sslmode') != 'disable'):
        raise StateError('LOOPBACK_CI_POSTGRES_REQUIRED')


class PostgresExecutionState(HistoryMixin):
    """Only disposable CI PostgreSQL on loopback; cannot use production DSNs."""
    domain = 'software'

    def __init__(self, journal, *, account=None):
        require_ci_journal(journal)
        self.journal = journal
        self.account = life.address(account) if account is not None else None
        self.schema = PG_SCHEMA
        self.lock = PG_LOCK
        if self.account:
            # Identifiers contain a fixed prefix and the validated 40 hex digits.
            self.schema = 'hl_sim_account_' + self.account[2:]
            self.lock = int(life.digest(['isolated_account', self.account])[:15], 16)

    _checked = staticmethod(checked)

    def initialize_account(self, *, recipient, roster, not_before_ms):
        from .experimental_account_simulation import account_policy
        if self.account is None:
            raise StateError('EXPLICIT_SIMULATION_ACCOUNT_REQUIRED')
        life.moment(not_before_ms)
        config = account_policy(recipient, roster)
        accounts = {role: self.account for role in ('long_account', 'short_account')}
        self._initialize(dict(version=VERSION, domain=self.domain, revision=0,
            not_before_ms=not_before_ms, routes=accounts, account_policy=config,
            sources={}, trades={}, requests={}, snapshots={}, budget=[], events=[]))

    def initialize(self, routes, *, not_before_ms):
        if self.account is not None:
            raise StateError('EXPLICIT_SIMULATION_ACCOUNT_POLICY_REQUIRED')
        self._initialize(initial(routes, not_before_ms))

    def _initialize(self, value):
        with self.journal._transaction() as conn:
            self.journal._ready(conn)
            conn.execute('SELECT pg_advisory_xact_lock(%s)', (self.lock,))
            conn.execute(f'CREATE SCHEMA IF NOT EXISTS {self.schema}')
            conn.execute(f'CREATE TABLE IF NOT EXISTS {self.schema}.state(singleton boolean PRIMARY KEY CHECK(singleton), value jsonb NOT NULL, checksum text NOT NULL)')
            conn.execute(f'REVOKE ALL ON SCHEMA {self.schema} FROM PUBLIC')
            conn.execute(f'REVOKE ALL ON {self.schema}.state FROM PUBLIC')
            row = conn.execute(f'SELECT value,checksum FROM {self.schema}.state WHERE singleton').fetchone()
            if row is None:
                conn.execute(f'INSERT INTO {self.schema}.state VALUES(true,%s::jsonb,%s)', (encode(value), life.digest(value)))
            else:
                actual = self._checked(*row)
                if actual['routes'] != value['routes'] or actual['not_before_ms'] != value['not_before_ms'] or (
                        actual.get('account_policy') != value.get('account_policy')):
                    raise StateError('ISOLATED_ROUTE_OR_ACTIVATION_CHANGED')

    def load(self):
        with self.journal._transaction() as conn:
            row = conn.execute(f'SELECT value,checksum FROM {self.schema}.state WHERE singleton').fetchone()
            if row is None:
                raise StateError('EXPLICIT_ISOLATED_INITIALIZATION_REQUIRED')
            return self._checked(*row)

    def mutate(self, transition):
        with self.journal._transaction() as conn:
            conn.execute('SELECT pg_advisory_xact_lock(%s)', (self.lock,))
            row = conn.execute(f'SELECT value,checksum FROM {self.schema}.state WHERE singleton FOR UPDATE').fetchone()
            if row is None:
                raise StateError('EXPLICIT_ISOLATED_INITIALIZATION_REQUIRED')
            value = self._checked(*row)
            immutable = {key: deepcopy(value[key]) for key in
                         ('version', 'domain', 'routes', 'not_before_ms', 'revision', 'account_policy')
                         if key in value}
            result = transition(value)
            if any(value.get(key) != prior for key, prior in immutable.items()):
                raise StateError('ISOLATED_STATE_IDENTITY_CHANGED')
            value['revision'] += 1
            conn.execute(f'UPDATE {self.schema}.state SET value=%s::jsonb,checksum=%s WHERE singleton', (encode(value), life.digest(value)))
        return deepcopy(result)
