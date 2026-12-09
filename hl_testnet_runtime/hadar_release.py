"""Authenticated source intake and an explicitly gated Hadar execution release."""
from copy import deepcopy
import json
import os
import re
import threading
import time

import approved_alert_contract as contract
from . import checks, experimental_plan_intake as intake, hadar_dispatch
from .card_sync_evidence import PublicReader
from .experimental_external_activity import request_pending
from .experimental_execution_runtime import FINAL, IsolatedExecutionRuntime, _source_active
from .experimental_plan_store import reduce_source
from .experimental_runtime_owner import OwnerError, ProcessLease
from .hadar_account_read import ADDRESS_ENV
from .hadar_release_observation import AccountObserver, ReadWait, SYMBOLS
from .hadar_release_state import DB_ENV, HadarJournal, HadarReadinessState, HadarTradingState
from .hadar_signal_relay import SECRET_ENV, permitted
from .request_budget import Budget
from .two_account_execution import SERVICE as YOAV_SERVICE

MODE = 'observe_v1'
EXECUTION_MODE = 'execution_v1'
FENCE_ENV = 'HADAR_SOURCE_NOT_BEFORE'
ENTRY_ENV = 'HADAR_ENTRIES_ENABLED'
EXECUTION_FENCE_ENV = 'HADAR_EXECUTION_NOT_BEFORE'
COMMIT_ENV = 'HADAR_EXECUTION_APPROVED_COMMIT'
PRICE_ARCHIVE_ENV = 'HADAR_PRICE_ARCHIVE_URL'
HADAR_SERVICE = 'srv-dcbhkstg1s2s73d0u6mg'
PILOT_WATCH_FAMILIES = frozenset(('xrp_liquidity_inverse', contract.HYPE_WATCH_FAMILY))
_status = 'HADAR_RELEASE_NOT_CONFIGURED'
_service = None


class IntakeError(ValueError):
    pass


class EntryReview(IsolatedExecutionRuntime):
    """Reuse the shared entry planner with provisional state only."""
    def __init__(self, store):
        self.store = store

    def evaluate(self, state, context, now, occurrences):
        trial = deepcopy(state)
        self._cycle_proposal(trial, context, now, entries_enabled=False)
        results = {}
        for cid in sorted(occurrences, key=lambda key: (
                trial['sources'][key]['source']['source_at'], key)):
            item = trial['sources'][cid]
            if not _source_active(item, now):
                continue
            try:
                proposal = self._admit(trial, cid, context, now)
            except (ValueError, KeyError, TypeError) as exc:
                reason = str(exc)
                reason = reason if reason in ('FRESH_EXACT_ENTRY_ACCOUNT_REQUIRED',
                    'TESTNET_MARK_OUTSIDE_ORIGINAL_EXITS', 'PRICES_COLLAPSED_AFTER_ROUNDING',
                    'OUTSIDE_LAB_SIZE_BOUNDS', 'MARK_NOTIONAL_EXCEEDS_LAB_CAP') else 'HADAR_ENTRY_EVIDENCE_UNVERIFIED'
                results[cid] = dict(decision=reason)
            else:
                if proposal is None:
                    reason = trial.get('entry_blocked', {}).get(cid, 'ENTRY_DEFERRED')
                    results[cid] = dict(decision=reason)
                    continue
                trade = trial['trades'][cid]
                results[cid] = dict(decision='WOULD_ENTER', quantity=proposal['quantity'],
                    allocation_usd=trade['simulation_risk']['balance_usd'],
                    planned_risk_usd=trade['simulation_risk']['planned_usd'])
        return results


class Service:
    probe_symbols = SYMBOLS

    def __init__(self, store, observer, key):
        if not isinstance(key, str) or not intake.HEX.fullmatch(key):
            raise IntakeError('HADAR_INTAKE_SECRET_REQUIRED')
        self.store, self.observer, self.key = store, observer, key
        self.reviewer = EntryReview(store)
        self.wake = threading.Event()
        self.entry_status = 'AWAITING_APPROVED_ALERT'
        self.signer_status = 'API_WALLET_UNCHECKED'
        self.collateral_status = 'COLLATERAL_NOT_OBSERVED'

    def ingest(self, message, *, now, not_before):
        if not permitted(message):
            raise IntakeError('FORMULA_NOT_ROUTED_TO_HADAR')
        cid = message['occurrence_id']
        def receive(state):
            if not_before != contract.iso_ms(state['not_before_ms']):
                raise IntakeError('HADAR_SOURCE_FENCE_CHANGED')
            source, changed = reduce_source(state['sources'].get(cid), message,
                now=now, not_before=not_before, domain=self.store.domain)
            if changed:
                if (self.store.domain == 'mainnet' and message['family'] == 'r2732'
                        and not hadar_dispatch.pilot_entry_allowed(message)
                        and source['entry_permission'] == 'WAITING' and cid not in state['trades']):
                    source.update(entry_permission='RETIRED', terminal_reason='HADAR_PILOT_ENTRY_PAUSED')
                state['sources'][cid] = source
                state['events'].append(dict(occurrence_id=cid, kind='SOURCE_' + message['kind'],
                                            at_ms=contract.moment_ms(now), recipient='hadar'))
                if source['entry_permission'] == 'RETIRED':
                    state.setdefault('readiness_decisions', {})[cid] = dict(
                        decision=source['terminal_reason'], observed_at_ms=contract.moment_ms(now),
                        origin_expires_at=message['expires_at'], recipient='hadar', execution_enabled=False)
            return dict(recipient='hadar', occurrence_id=cid, source_sequence=message['source_sequence'],
                status='RECORDED' if changed else 'DUPLICATE', record_only=True)
        receipt = self.store.mutate_sources(receive, [cid], skip_unchanged=True)
        if receipt['status'] == 'RECORDED':
            self.wake.set()
        return receipt

    def accept(self, raw, headers):
        now = self.observer.now()
        if not intake.authenticate(self.key, headers.get('X-Plan-Timestamp'),
                                   headers.get('X-Plan-Signature'), raw, now / 1000):
            raise IntakeError('HADAR_AUTHENTICATION_REQUIRED')
        return intake.accept(raw, self, now=contract.iso_ms(now),
                             not_before=contract.iso_ms(self.store.not_before_ms))

    def probe(self):
        self.signer_status = self.observer.check_signer()
        sample = self.observer.observe(self.probe_symbols)
        self.collateral_status = 'COLLATERAL_OBSERVED'
        return sample

    def _review(self, state, messages, *, defer=False):
        if not messages:
            return {}
        review_state = state
        if self.store.domain == 'mainnet':
            # Shadow admission uses current venue collateral and coin activity,
            # independently of the live journal's orders and reservations.
            review_state = {**state, 'sources': {cid: state['sources'][cid] for cid in messages},
                'trades': {}, 'requests': {}, 'snapshots': {}, 'formula_states': {}}
        start = self.observer.now()
        eligible = {cid: msg for cid, msg in messages.items()
                    if contract.moment_ms(msg['approved_at']) <= start < contract.moment_ms(msg['expires_at'])}
        results = {}
        if defer:
            results.update({cid: dict(decision='OBSERVATION_DEFERRED_FOR_SOL') for cid in eligible
                            if cid not in state.get('readiness_decisions', {})})
        elif eligible:
            coins = {msg['symbol'] for msg in eligible.values()}
            try:
                initial = self.observer.observe(coins)
                first = self.reviewer.evaluate(review_state, self.observer.context(review_state, initial),
                                               self.observer.now(), eligible)
                if any(result['decision'] == 'WOULD_ENTER' for result in first.values()):
                    final = self.observer.observe(coins)
                    first = self.reviewer.evaluate(review_state, self.observer.context(review_state, final),
                                                   self.observer.now(), eligible)
                self.collateral_status = 'COLLATERAL_OBSERVED'
                results.update(first)
            except ReadWait as exc:
                results.update({cid: dict(decision=str(exc)) for cid in eligible})
            except (ValueError, KeyError, TypeError):
                results.update({cid: dict(decision='WAITING_FOR_FRESH_ACCOUNT_OBSERVATION') for cid in eligible})
        now = self.observer.now()
        if not results and not any(now >= contract.moment_ms(msg['expires_at']) for msg in messages.values()):
            return {}
        def commit(current):
            if current['revision'] != state['revision']:
                return {}
            changed = {}
            for cid, msg in messages.items():
                expires = contract.moment_ms(msg['expires_at'])
                result = results.get(cid)
                if now >= expires:
                    current['sources'][cid].update(entry_permission='RETIRED',
                        terminal_reason='ENTRY_WINDOW_EXPIRED')
                    result = dict(decision='ENTRY_WINDOW_EXPIRED')
                if result is None:
                    continue
                record = dict(**result, origin_expires_at=msg['expires_at'], observed_at_ms=now,
                    recipient='hadar', execution_enabled=False, signer=self.signer_status)
                current.setdefault('readiness_decisions', {})[cid] = record
                changed[cid] = record
            return changed
        decisions = self.store.mutate(commit)
        if decisions:
            self.entry_status = 'DECISION_RECORDED'
        return decisions

    def _pending_reviews(self, state):
        reviews = state.get('readiness_decisions', {})
        return {cid: row['source'] for cid, row in state['sources'].items()
                if row['entry_permission'] == 'WAITING'
                and reviews.get(cid, {}).get('decision') != 'WOULD_ENTER'}

    def tick(self):
        state = self.store.load()
        return self._review(state, self._pending_reviews(state))


class ExecutionService(Service):
    probe_symbols = ('SOL',)

    def __init__(self, store, observer, key, owner, budget, prices):
        from .hadar_execution import HadarExecutionRuntime, HadarVenue
        super().__init__(store, observer, key)
        self.worker = HadarExecutionRuntime(HadarVenue(store, observer, owner, budget, prices))

    def tick(self):
        state = self.store.load()
        waiting = any(source['entry_permission'] == 'WAITING' and cid not in state['trades']
                      and hadar_dispatch.pilot_entry_allowed(source['source'])
                      for cid, source in state['sources'].items())
        active = any(trade['phase'] not in FINAL for trade in state['trades'].values())
        result = None
        defer = False
        if waiting or active:
            reconciling = any(request_pending(state, request) for request in state['requests'].values())
            result = self.worker.run_once(entries_enabled=self.worker.venue.entries_enabled())
            state = self.store.load()
            defer = (reconciling or (waiting and self.worker.venue.entries_enabled())
                     or result['status'] != 'OBSERVED_NO_ACTION'
                     or any(request_pending(state, request) for request in state['requests'].values()))
        watches = {cid: msg for cid, msg in self._pending_reviews(state).items()
                   if msg['family'] in PILOT_WATCH_FAMILIES}
        decisions = self._review(state, watches, defer=defer)
        if not waiting and not active and state['sources']:
            self.worker._compact_history()
        if result is not None:
            self.entry_status = result['status']
            return result
        return decisions


def configuration(env):
    mode, entries = env.get('HADAR_RELEASE_MODE'), env.get(ENTRY_ENV, 'false')
    if (env.get('RENDER_SERVICE_ID') == YOAV_SERVICE
            or any(name.startswith('HL_TESTNET_') and value for name, value in env.items())):
        raise IntakeError('HADAR_READINESS_MODE_REQUIRED')
    if mode == MODE and entries == 'false':
        state_type, fence = HadarReadinessState, FENCE_ENV
    elif mode == EXECUTION_MODE and entries in ('false', 'true'):
        commit = env.get(COMMIT_ENV, '')
        if (env.get('RENDER_SERVICE_ID') != HADAR_SERVICE or not re.fullmatch(r'[0-9a-f]{40}', commit)
                or env.get('RENDER_GIT_COMMIT') != commit):
            raise IntakeError('HADAR_EXACT_APPROVED_EXECUTION_COMMIT_REQUIRED')
        state_type, fence = HadarTradingState, EXECUTION_FENCE_ENV
    else:
        raise IntakeError('HADAR_READINESS_MODE_REQUIRED')
    try:
        journal = HadarJournal(env[DB_ENV])
        return state_type(journal, env[ADDRESS_ENV], contract.moment_ms(env[fence]))
    except (ValueError, KeyError, TypeError):
        raise IntakeError('HADAR_READINESS_CONFIGURATION_REQUIRED') from None


def _setup(env, *, store=None, owner=None, clock=None, price_evidence=None):
    store = configuration(env) if store is None else store
    state = store.load()
    if not state.get('history'):
        raise IntakeError('HADAR_JOURNAL_REQUIRES_INITIALIZATION')
    budget = Budget(store.journal)
    observer = AccountObserver(store.account, env, checks.InfoReader(budget=budget),
        PublicReader(budget=budget), clock or (lambda: time.time_ns() // 1_000_000))
    if type(store) is HadarTradingState:
        from .experimental_price_evidence import ArchivedPriceEvidence
        from .experimental_source_archive import ReadOnlySourceArchive
        if price_evidence is None:
            price_evidence = ArchivedPriceEvidence(ReadOnlySourceArchive(env.get(PRICE_ARCHIVE_ENV)))
        return ExecutionService(store, observer, env[SECRET_ENV], owner, budget, price_evidence)
    return Service(store, observer, env[SECRET_ENV])


def _loop(env):
    global _status, _service
    owner = None
    try:
        store = configuration(env)
        owner = ProcessLease.for_hadar(store.journal)
        while True:
            try:
                owner.acquire()
                break
            except OwnerError as exc:
                if str(exc) != 'EXPERIMENTAL_OWNER_ALREADY_HELD':
                    raise
                _status = 'HADAR_WAITING_FOR_PREVIOUS_OWNER'
                time.sleep(5)
        service = _setup(env, store=store, owner=owner)
        _service = service
        _status = 'HADAR_EXECUTION_INTAKE_READY' if type(service) is ExecutionService else 'HADAR_READ_ONLY_INTAKE_READY'
    except Exception:
        if owner is not None:
            owner.release()
        _status = 'HADAR_READINESS_STARTUP_UNAVAILABLE'
        return
    next_probe = 0
    while True:
        _service.wake.clear()
        try:
            owner.verify()
        except ValueError:
            _service = None
            _status = 'HADAR_OWNER_UNAVAILABLE'
            return
        if _service.observer.now() >= next_probe:
            try:
                _service.probe()
                next_probe = _service.observer.now() + 300_000
            except (ValueError, RuntimeError):
                next_probe = _service.observer.now() + 65_000
        try:
            _service.tick()
        except (ValueError, RuntimeError):
            pass
        _service.wake.wait(5)


def post_worker_init(_worker):
    threading.Thread(target=_loop, args=(os.environ,), daemon=True,
                     name='hadar-release-observer').start()


def serve(service, environ):
    if (environ.get('REQUEST_METHOD') != 'POST' or environ.get('PATH_INFO') != intake.PATH
            or environ.get('QUERY_STRING') or environ.get('CONTENT_TYPE') != 'application/json'):
        return '404 Not Found', dict(status='NOT_FOUND')
    if service is None:
        return '503 Service Unavailable', dict(status='HADAR_INTAKE_UNAVAILABLE')
    length = environ.get('CONTENT_LENGTH', '')
    if not isinstance(length, str) or not length.isascii() or not length.isdecimal() or len(length) > 5 or not 0 < int(length) <= intake.MAX_BYTES:
        return '413 Content Too Large', dict(status='INVALID_CONTENT_LENGTH')
    raw = environ['wsgi.input'].read(int(length))
    if len(raw) != int(length):
        return '400 Bad Request', dict(status='INVALID_ALERT')
    try:
        return '200 OK', service.accept(raw, {
            'X-Plan-Timestamp': environ.get('HTTP_X_PLAN_TIMESTAMP'),
            'X-Plan-Signature': environ.get('HTTP_X_PLAN_SIGNATURE')})
    except IntakeError as exc:
        return '403 Forbidden', dict(status=str(exc))
    except Exception:
        return '503 Service Unavailable', dict(status='HADAR_INTAKE_UNAVAILABLE')


def application(environ, start_response):
    if environ.get('REQUEST_METHOD') == 'GET' and environ.get('PATH_INFO') == '/healthz' and not environ.get('QUERY_STRING'):
        status = '200 OK'
        value = dict(status=_status, recipient='hadar', mode='read_only', execution_enabled=False)
        if _service is not None:
            value.update(signer=_service.signer_status, collateral=_service.collateral_status,
                         entry_review=_service.entry_status)
            if type(_service) is ExecutionService:
                value.update(mode='execution', protection_enabled=True,
                             execution_enabled=_service.worker.venue.entries_enabled())
    else:
        status, value = serve(_service, environ)
    raw = json.dumps(value, separators=(',', ':'), allow_nan=False).encode()
    start_response(status, [('Content-Type', 'application/json'), ('Cache-Control', 'no-store'),
                            ('Content-Length', str(len(raw)))])
    return [raw]


def initialize():
    store = configuration(os.environ)
    store.journal.bootstrap()
    store.initialize_readiness()
    Budget(store.journal).initialize()
    print('HADAR_READINESS_JOURNAL_INITIALIZED')


if __name__ == '__main__':
    import argparse
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('operation', choices=['initialize'])
    parser.parse_args()
    initialize()
