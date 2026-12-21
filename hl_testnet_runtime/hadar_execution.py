"""Single-account execution composition for the Hadar release."""
import json
import logging
from threading import Lock
from uuid import uuid4

from . import card_lifecycle as life, checks, filled_quantity_dispatch as wire
from .card_sync_evidence import PublicReader, SyncError
from . import experimental_account_simulation as accounts
from . import experimental_external_activity as external
from . import hadar_compounding as compounding
from .formula_accounting import AccountingError
from .experimental_execution_runtime import FINAL, IsolatedExecutionRuntime, _lane, _remaining, _source_active, _sum
from .experimental_live_dispatch import LiveDispatchError, post_exchange
from .experimental_live_runtime import LOCAL_ENTRY_REFUSALS, TestnetExecutionRuntime
from .experimental_price_evidence import ArchivedPriceEvidence, MAX_SAMPLE_AGE_MS, MINUTE_MS, PriceEvidenceError
from .experimental_runtime_owner import ProcessLease
from .hadar_account_read import _retry_delay
from .hadar_dispatch import HadarDispatchError, SignerLinkReadError, request_expires_at, signed_payload
from .hadar_execution_evidence import execution_context
from .hadar_release_observation import AccountObserver, ReadWait, observation_failure_reason
from .hadar_release_state import HadarTradingState
from .request_budget import Budget, BudgetError, request_weight

ENTRY_ENV = 'HADAR_ENTRIES_ENABLED'
LOG = logging.getLogger(__name__)


class HadarUnsent(wire.DefinitelyUnsent):
    """Local pre-HTTP failure for the exact original request and its own claim."""
    def __init__(self, request, token, reason):
        self._identity = self.identity(request)
        self.token = token
        self.reason = reason
        wire.DispatchError.__init__(self, reason)

    def owns_current(self, current, request):
        if current == request:
            return True
        return (current.get('hadar_signature_claim') == self.token
                and {k: v for k, v in current.items()
                     if k not in ('hadar_signature_claim', 'hadar_signature_claim_at_ms')} == request)


class HadarVenue:
    def __init__(self, store, observer, owner, budget, price_evidence):
        if (type(store) is not HadarTradingState or type(observer) is not AccountObserver
                or type(owner) is not ProcessLease or type(budget) is not Budget
                or store.journal is not owner.journal or store.journal is not budget.journal
                or store.account != observer.account or type(price_evidence) is not ArchivedPriceEvidence
                or not price_evidence.archive.configured):
            raise HadarDispatchError('HADAR_EXACT_EXECUTION_COMPOSITION_REQUIRED')
        self.store, self.observer, self.owner, self.budget = store, observer, owner, budget
        self.now = observer.now
        self.prices = price_evidence
        observer.protection_info = checks.InfoReader(budget=budget, priority='protection')
        self.sent = 0
        self.wait_status = None

    def entries_enabled(self):
        return self.observer.env.get(ENTRY_ENV) == 'true'

    def collect(self, state):
        self.wait_status = None
        now = self.now()
        candidates = {cid for cid, source in state['sources'].items() if _source_active(source, now)}
        symbols = {state['sources'][cid]['source']['symbol'] for cid in candidates}
        symbols.update(t['symbol'] for t in state['trades'].values() if t['phase'] not in FINAL)
        pending = [r for r in state['requests'].values() if external.request_pending(state, r)]
        eligible_cids = {r['proposal']['card_id'] for r in pending if r['proposal']['operation'] == 'ENTRY'
            and r['proposal']['card_id'] in candidates and not r.get('hadar_signature_claim')
            and 0 <= now - r['attempt_at_ms'] <= accounts.FRESH_MS}
        if not pending:
            eligible_cids = candidates - state['trades'].keys()
        entry_symbols = {state['sources'][cid]['source']['symbol'] for cid in eligible_cids}
        try:
            sample = self.observer.observe(symbols, for_entry=self.entries_enabled() and bool(entry_symbols),
                                           entry_symbols=entry_symbols)
            context = self.observer.context(state, sample)
            context = execution_context(self.store, self.observer, state, sample, context)
        except ReadWait as exc:
            self.wait_status = str(exc)
            raise accounts.ObservationUnavailable(str(exc), reason=exc.reason) from None
        except Exception as exc:
            if getattr(exc, 'http_status', None) == 429:
                self.observer.retry_at = self.now() + 1000 * _retry_delay(getattr(exc, 'retry_after', None))
                self.wait_status = 'WAITING_FOR_HYPERLIQUID_RATE_LIMIT'
                raise accounts.ObservationUnavailable('WAITING_FOR_HYPERLIQUID_RATE_LIMIT') from None
            raise accounts.ObservationUnavailable('HADAR_ACCOUNT_OBSERVATION_UNAVAILABLE',
                                                  reason=observation_failure_reason(exc)) from None
        context['bars'] = {}
        context['source_archive_errors'] = {}
        for cid, trade in state['trades'].items():
            if (trade['phase'] in FINAL or trade['source']['family'] != 'r2732'
                    or 'STOP' not in trade['order_legs'].values()):
                continue
            try:
                cursor = (trade.get('condition') or {}).get('cursor_ms')
                context['bars'][cid] = self.prices.closed_bars_since(trade['source'], self.now(), cursor)
            except PriceEvidenceError as exc:
                # Idle or delayed source candles do not replace the venue stop.
                # The established reducer retains the last verified stop.
                context['bars'][cid] = []
                context['source_archive_errors'][cid] = str(exc)
        return context

    def _check_live_lane(self, state, proposal):
        account, symbol = self.store.account, proposal['symbol']
        lane = _lane(account, symbol)
        snapshot = state['snapshots'].get(lane)
        if (snapshot is None or lane in state.get('simulation_market_blocks', {})
                or not 0 <= self.now() - snapshot['at_ms'] <= accounts.FRESH_MS):
            raise HadarDispatchError('HADAR_FRESH_OWNED_LANE_REQUIRED')
        # A new manual order or a changed net position during preparation
        # invalidates the prepared attempt, including protective amendments.
        current_orders, clearing = wire.joined_public_reads(
            lambda: self.observer.public.read('frontendOpenOrders', account),
            lambda: self.observer.public.read('clearinghouseState', account))
        if not isinstance(current_orders, list) or len(current_orders) > 10000:
            raise HadarDispatchError('HADAR_INCOMPLETE_OPEN_ORDER_LIST')
        expected = {int(row['oid']): row for row in snapshot['orders'] if row['status'] == 'OPEN'}
        actual = [row for row in current_orders if row['coin'] == symbol]
        if len(actual) != len(expected) or {row['oid'] for row in actual} != set(expected):
            raise HadarDispatchError('HADAR_LANE_CHANGED_BEFORE_TRANSPORT')
        for row in actual:
            journal = expected[row['oid']]
            order = journal['wire_order']
            filled = sum(life.number(fill['quantity']) for fill in journal['fills'])
            if (row.get('cloid', journal['cloid']) != journal['cloid']
                    or row.get('side') != ('B' if order['b'] else 'A')
                    or row.get('reduceOnly') is not order['r']
                    or life.number(row['limitPx']) != life.number(order['p'])
                    or life.number(row['sz']) != life.number(order['s']) - filled):
                raise HadarDispatchError('HADAR_LANE_CHANGED_BEFORE_TRANSPORT')
        positions = [row['position']['szi'] for row in clearing['assetPositions']
                     if row['position']['coin'] == symbol]
        if len(positions) > 1 or life.number(positions[0] if positions else '0', signed=True) != life.number(
                snapshot['position_quantity'], signed=True):
            raise HadarDispatchError('HADAR_LANE_CHANGED_BEFORE_TRANSPORT')

    def send(self, request):
        proposal = request['proposal']
        token = uuid4().hex
        entry = proposal['operation'] == 'ENTRY'
        try:
            self.owner.verify()
            state = self.store.load()
            if state['requests'].get(request['request_id']) != request:
                raise HadarDispatchError('HADAR_EXACT_UNCLAIMED_REQUEST_REQUIRED')
            for attempt in range(2):
                self._check_live_lane(state, proposal)
                try:
                    payload = signed_payload(self.store, self.observer, request, self.owner,
                        entries_enabled=self.entries_enabled(), claim_token=token, expected_revision=state['revision'])
                    break
                except SignerLinkReadError as exc:
                    if not (entry and attempt == 0 and exc.transient and self.entries_enabled()
                            and self.now() < request_expires_at(request)
                            and _source_active(state['sources'][proposal['card_id']], self.now())):
                        raise
            body = json.dumps(payload, allow_nan=False, separators=(',', ':')).encode()
            if len(body) > 16384:
                raise HadarDispatchError('HADAR_REQUEST_TOO_LARGE')
            permit = self.budget.acquire('/exchange', dict(action=payload['action']),
                priority='background' if entry else 'protection')
            admission = wire.TransportAdmission(proposal, permit)
            admission.bind(request)
            current = self.store.load()
            if (current['revision'] != state['revision'] + 1
                    or current['requests'][request['request_id']].get('hadar_signature_claim') != token):
                raise HadarDispatchError('CONCURRENT_OBSERVATION_RELOAD_REQUIRED')
            if entry and (not self.entries_enabled() or not _source_active(
                    current['sources'][proposal['card_id']], self.now())):
                raise HadarDispatchError('HADAR_ENTRY_AUTHORITY_NOT_CURRENT')
            self.owner.verify()
            admission.consume(request)
            if self.now() >= payload['expiresAfter']:
                raise HadarDispatchError('HADAR_DURABLE_REQUEST_EXPIRED')
        except (ValueError, TypeError, KeyError) as exc:
            if getattr(exc, 'http_status', None) == 429:
                self.observer.retry_at = self.now() + 1000 * _retry_delay(getattr(exc, 'retry_after', None))
            if isinstance(exc, HadarDispatchError):
                reason = str(exc)
            elif entry and isinstance(exc, (checks.Blocked, SyncError, BudgetError)):
                reason = observation_failure_reason(exc)
            else:
                reason = 'HADAR_PRETRANSPORT_UNAVAILABLE'
            certificate = HadarUnsent(request, token, reason)
            saved = self.store.load()['requests'].get(request['request_id'], {})
            if not certificate.owns_current(saved, request):
                raise LiveDispatchError('HADAR_UNCERTAIN_TRANSPORT_CLAIM') from None
            raise certificate from None

        def counted():
            self.sent += 1
        # From here on neither an exception nor a timeout is proof of no send.
        return post_exchange(body, action_kind=payload['action']['type'],
                             account=self.store.account, on_request=counted)


class HadarExecutionRuntime(IsolatedExecutionRuntime):
    """Use the established lifecycle with an explicitly scoped live venue."""
    _rejection_key = staticmethod(TestnetExecutionRuntime._rejection_key)

    def __init__(self, venue):
        if type(venue) is not HadarVenue:
            raise HadarDispatchError('HADAR_EXACT_EXECUTION_VENUE_REQUIRED')
        self.venue, self.store = venue, venue.store
        self._cycle_lock = Lock()
        self.store.load()

    def run_once(self, *, entries_enabled=False):
        with self._cycle_lock:
            self.venue.owner.verify()
            if not self.store.load().get(compounding.LEDGER, {}).get('ready'):
                self._discover_portfolios()
            self.venue.observer.public = PublicReader(budget=self.venue.budget, priority='protection')
            result = super().run_once(entries_enabled=entries_enabled and self.venue.entries_enabled())
            if 'operation' not in result:
                self.settle_portfolios(self.store.load())
            if result['status'] == 'WAITING_FOR_FRESH_ACCOUNT_OBSERVATION' and self.venue.wait_status:
                result['status'] = self.venue.wait_status
            if result['status'] == 'SOFTWARE_ATTEMPT_RECORDED_AWAITING_OBSERVATION':
                result['status'] = 'HADAR_ATTEMPT_RECORDED_AWAITING_OBSERVATION'
            return {**{key: result[key] for key in ('status', 'operation') if key in result},
                    'mode': 'hadar_mainnet', 'real_exchange_requests_sent': self.venue.sent}

    @staticmethod
    def _exact_unclaimed_entry(state, request):
        current = state['requests'].get(request['request_id'])
        cid = request['proposal']['card_id']
        trade = state['trades'].get(cid, {})
        return (current == request and request.get('phase') == 'OUTCOME_UNKNOWN'
                and cid in state['sources'] and trade.get('entry_request') == request['request_id']
                and trade.get('phase') == 'OUTCOME_UNKNOWN'
                and not trade.get('orders') and not trade.get('entry_fills') and not trade.get('exit_fills')
                and request['proposal']['operation'] == 'ENTRY'
                and request.get('reply') is None and request.get('observed_oid') is None
                and 'hadar_signature_claim' not in request
                and 'hadar_signature_claim_at_ms' not in request
                and not request.get('certified_unsent')
                and 'operational_retirement' not in request)

    @staticmethod
    def _retryable_final_observation(reason):
        # No repeat on risk refusals, unknown results, quota/backoff, malformed
        # exchange answers or unexpected internal exceptions.
        return (reason in ('HADAR_HYPERLIQUID_READ_FAILED', 'HADAR_INTERNAL_REVISION_CHANGED',
                           'HADAR_ACCOUNT_OBSERVATION_STALE', 'HADAR_ACCOUNT_OBSERVATION_MISSING',
                           'HADAR_ACCOUNT_INVENTORY_INCOMPLETE', 'HADAR_ENTRY_EVIDENCE_MISSING',
                           'HADAR_COLLATERAL_MODE_CHANGED')
                or (reason.startswith('HADAR_HYPERLIQUID_HTTP_5')
                    and len(reason) == len('HADAR_HYPERLIQUID_HTTP_500')
                    and reason[-2:].isdigit()))

    def _recheck_precondition(self, state, request):
        cid = request['proposal']['card_id']
        now = self.venue.now()
        if (not self.venue.entries_enabled()
                or not _source_active(state['sources'][cid], now)):
            return 'SOURCE_NOT_ACTIVE_AT_TRANSPORT'
        if now >= request_expires_at(request):
            return 'HADAR_DURABLE_REQUEST_EXPIRED'
        if any(r['request_id'] != request['request_id'] and external.request_pending(state, r)
               for r in state['requests'].values()):
            return 'HADAR_OTHER_REQUEST_OUTCOME_UNKNOWN'
        if self.venue.observer.retry_at > now:
            return 'WAITING_FOR_HYPERLIQUID_RATE_LIMIT'
        return None

    def _recheck_budget(self):
        # Existing background budget admits the necessary account/market plan.
        # The spot read is included conservatively; public reconciliation still
        # acquires each ordinary protection permit. Capacity is only a hint;
        # all actual requests and final transport retain their own permits.
        types = ('userAbstraction', 'clearinghouseState', 'spotClearinghouseState',
                 'metaAndAssetCtxs', 'userRateLimit', 'activeAssetData', 'userAbstraction')
        weight = sum(request_weight('/info', {'type': kind}) for kind in types)
        try:
            if self.venue.budget.capacity(requested_weight=weight, priority='background')['eligible'] is not True:
                return 'TESTNET_REQUEST_BUDGET_EXHAUSTED'
        except BudgetError as exc:
            return str(exc)
        return None

    @staticmethod
    def _prepared_order_observed(request, context):
        # Even a terminal order with zero fills is possible previous submission.
        # Never convert any such evidence into a certified-unsent tombstone.
        if not isinstance(context, dict):
            return False
        if request['request_id'] in context.get('order_status_seen_requests', ()):
            return True
        if not isinstance(context.get('snapshots'), list):
            return False
        cloid = wire.requested_order(request['proposal']['action'])['c']
        return any(order.get('cloid') == cloid
                   for snapshot in context['snapshots'] if isinstance(snapshot, dict)
                   and isinstance(snapshot.get('orders'), list)
                   for order in snapshot['orders'] if isinstance(order, dict))

    def _final_entry_gate(self, request):
        """One extra information-only observation before the one send boundary.

        Re-use the same durable, unclaimed attempt. A failed or uncertain
        commit cannot advance to transport; no signature is made in this loop.
        No retry is reachable after send() has been invoked.
        """
        rid, cid = request['request_id'], request['proposal']['card_id']
        for attempt in range(2):
            state = self.store.load()
            context, failure, read_started, read_finished = None, None, None, None
            if self._exact_unclaimed_entry(state, request):
                failure = self._recheck_precondition(state, request)
                if attempt and not failure:
                    self.venue.owner.verify()
                    failure = self._recheck_budget()
                    # Capacity checking does not freeze the source or journal.
                    state = self.store.load()
                    if not failure and self._exact_unclaimed_entry(state, request):
                        failure = self._recheck_precondition(state, request)
                if not failure and self._exact_unclaimed_entry(state, request):
                    read_started = self.venue.now()
                    try:
                        context = self._collect(state)
                    except accounts.ObservationUnavailable as exc:
                        failure = exc.reason
                    except (ValueError, KeyError, TypeError):
                        failure = 'HADAR_FINAL_LOCAL_EVIDENCE_INVALID'
                    finally:
                        read_finished = self.venue.now()

            def check(current_state):
                def diagnostics(event):
                    event.update(basis_revision=state['revision'],
                                 current_revision=current_state['revision'],
                                 read_started_at_ms=read_started, read_finished_at_ms=read_finished)
                    if failure is not None:
                        event['observation_failure'] = failure

                def record(kind, reason=None):
                    event = dict(kind=kind, occurrence_id=cid, request_id=rid,
                                 at_ms=self.venue.now())
                    if reason is not None:
                        event['reason'] = reason
                    diagnostics(event)
                    current_state['events'].append(event)

                if not self._exact_unclaimed_entry(current_state, request):
                    record('FINAL_ENTRY_CHECK_WITHHELD', 'HADAR_PREVIOUS_SUBMISSION_UNCERTAIN')
                    return 'OUTCOME_UNKNOWN_RECONCILIATION_REQUIRED'
                if self._prepared_order_observed(request, context):
                    record('FINAL_ENTRY_CHECK_WITHHELD', 'HADAR_PREPARED_ORDER_ALREADY_OBSERVED')
                    return 'OUTCOME_UNKNOWN_RECONCILIATION_REQUIRED'
                current = current_state['requests'][rid]
                try:
                    reason = self._recheck_precondition(current_state, request)
                    if reason is None:
                        reason = self._scoped_entry_block(current_state, current, context,
                            detailed=True, read_failure=failure)
                except (ValueError, KeyError, TypeError):
                    reason = 'HADAR_FINAL_LOCAL_EVIDENCE_INVALID'
                if reason is None:
                    if attempt:
                        record('FINAL_ENTRY_RECHECK_PASSED')
                    return None
                if not attempt and self._retryable_final_observation(reason):
                    # The original committed request is still exactly unclaimed
                    # and this code has not called transport. Commit the reason
                    # before making the bounded second observation.
                    record('FINAL_ENTRY_RECHECK_REQUIRED', reason)
                    return 'RECHECK'
                self._abort_scoped_entry(current_state, current, reason)
                diagnostics(current_state['events'][-1])
                return 'CANCELED_BEFORE_TRANSPORT'

            result = self.store.mutate(check)
            if result != 'RECHECK':
                return result
        raise HadarDispatchError('HADAR_FINAL_RECHECK_BOUND_EXCEEDED')

    def settle_portfolios(self, state):
        if not state.get(compounding.LEDGER, {}).get('ready'):
            self.venue.owner.verify()
            self._discover_portfolios()
            return
        trade = compounding.next_trade(state, self.venue.now())
        if trade is None:
            return
        self.venue.owner.verify()
        reader = PublicReader(budget=self.venue.budget, priority='background')
        try:
            result = compounding.collect(trade, reader)
        except (ValueError, OSError) as exc:
            reason = str(exc) if isinstance(exc, AccountingError) else 'FORMULA_COST_EVIDENCE_PENDING'
            result = None, None, None, reason
        self.venue.owner.verify()
        self.store.mutate(lambda current: compounding.record(current, trade, result, self.venue.now()))

    def _discover_portfolios(self):
        try:
            self.store.discover_closed_trades()
        except (ValueError, RuntimeError, OSError):
            # A history read failure closes entry admission through the ledger
            # gate. Continue the normal cycle so existing orders stay protected.
            LOG.warning('HADAR_HISTORY_RECONCILIATION_PENDING')

    def _scoped_risk(self, state, source):
        return compounding.risk_for(state, source['rule_id'])

    def _transport_admission(self, request, *, decision_at_ms, deadline_ms):
        # The live venue binds the PostgreSQL budget permit after preparation.
        return None

    def _certified_current(self, current, request, certificate):
        return current == request or (isinstance(certificate, HadarUnsent)
                                      and certificate.owns_current(current, request))

    def _reconcile_rejections(self, state, context, now):
        facts = [fact for fact in context['rejected_requests']
                 if _lane(fact['account'], fact['symbol']) not in state['simulation_market_blocks']]
        TestnetExecutionRuntime._rejections(self, state, {'rejected_requests': facts}, now)

    def _cycle_proposal(self, state, context, now, *, entries_enabled):
        observation = context.get('manual_closure_observation')
        if observation and context.get('basis_revision') == state['revision']:
            accounts.inventory(state, context, now)
            external.apply(state, observation, now_ms=now)
        proposal = super()._cycle_proposal(state, context, now, entries_enabled=entries_enabled)
        blocked_entries = state.get('entry_blocked', {})
        for lane, reason in context.get('manual_closure_wait_reasons', {}).items():
            if state['simulation_market_blocks'].get(lane) == 'MANUAL_OR_UNATTRIBUTED_MARKET_ACTIVITY':
                state['simulation_market_blocks'][lane] = reason
                for cid, source in state['sources'].items():
                    if (_lane(self.store.account, source['source']['symbol']) == lane
                            and blocked_entries.get(cid) == 'MANUAL_OR_UNATTRIBUTED_MARKET_ACTIVITY'):
                        blocked_entries[cid] = reason
        return proposal

    def _admit(self, state, cid, context, now, *, risk_snapshot=None):
        # An observation funded for protection can resolve the last unknown
        # request mid-cycle. Save that proof and admit only on a new risk read.
        if (cid not in state['trades'] and _source_active(state['sources'][cid], now)
                and cid not in context['entry_accounts']):
            state.setdefault('entry_blocked', {})[cid] = 'FRESH_EXACT_ENTRY_ACCOUNT_REQUIRED'
            return None
        try:
            return super()._admit(state, cid, context, now, risk_snapshot=risk_snapshot)
        except AccountingError as exc:
            state.setdefault('entry_blocked', {})[cid] = str(exc)
            return None
        except ValueError as exc:
            if str(exc) not in LOCAL_ENTRY_REFUSALS:
                raise
            state.setdefault('entry_blocked', {})[cid] = str(exc)
            return None

    def _snapshot(self, state, snapshot, now, *, orders_only=False):
        super()._snapshot(state, snapshot, now, orders_only=orders_only)
        for trade in state['trades'].values():
            if (trade['account'], trade['symbol']) != (snapshot['account'], snapshot['symbol']):
                continue
            trade['executed_quantities'] = dict(order_quantity=trade['quantity'],
                entry_filled=life.text(_sum(trade['entry_fills'])),
                position_open=life.text(_remaining(trade)),
                account_position_reconciled=not orders_only)

    def _maintain_candidate(self, state, context, now):
        proposal = super()._maintain_candidate(state, context, now)
        if proposal is None:
            return None
        trade = state['trades'][proposal['card_id']]
        if self._rejection_key(proposal) in trade.get('rejection_circuit', {}):
            return None
        return proposal

    def _conditional(self, trade, context, now):
        price = super()._conditional(trade, context, now)
        cid = trade['cid']
        if cid in context['bars']:
            bars = context['bars'][cid]
            reason = context['source_archive_errors'].get(cid)
            if reason is None and not bars:
                reason = 'NO_CLOSED_SOURCE_REFERENCE_WINDOW'
            elif reason is None and now - bars[-1]['open_at_ms'] - MINUTE_MS > MAX_SAMPLE_AGE_MS:
                reason = 'SOURCE_CLOSED_RANGE_STALE'
            if reason is None:
                trade.pop('source_archive_wait_reason', None)
            else:
                trade['source_archive_wait_reason'] = reason
        return price
