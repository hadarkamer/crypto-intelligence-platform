"""Opt-in isolated experimental execution worker, never registered by the app.

A software exchange is injected at the ONLY transport boundary. The worker
performs real durable transactions, atomic account-wide admission, order/fill
reconciliation, protection and finality. No signer, HTTP client or real venue is
constructed here. Live transport/release/emergency-supervisor integration is NOT
implemented or authorized by this module; readiness advertises that limitation.

The existing same-symbol fence remains: pooled reduce-only orders cannot provide
independent per-formula OCO guarantees. Unknown submissions never get retried.
"""
from copy import deepcopy
from decimal import Decimal, ROUND_DOWN, localcontext

import approved_alert_contract as contract
from . import card_lifecycle as life, price_precision, request_budget
from . import experimental_external_activity as external
from . import experimental_account_simulation as accounts
from . import filled_quantity_dispatch as wire, r2732_entry, r2732_conditional_stop
from . import maxpain_execution, experimental_allocations, two_account_execution as roles
from .experimental_plan_store import reduce_source, retire_suspended_entry, moment
from .experimental_execution_state import ExecutionState, PostgresExecutionState, StateError
from .risk_policy import budget, assert_new_entry_budget
from .experimental_execution_prices import prepare as prepare_prices, entry_mark_allowed
from . import experimental_shared_market as shared_market
from . import doge_partial_execution as doge
from . import hype_watch_execution as hype_watch

VERSION = 'experimental-isolated-worker-v1'
MODE = 'explicit_software_exchange_only_v1'
FINAL = frozenset(('CLOSED', 'CANCELED_WITHOUT_FILL', 'MANUALLY_CLOSED'))
TERMINAL = frozenset(('FILLED', 'CANCELED', 'REJECTED'))


class RuntimeError(StateError):
    pass


def readiness():
    return dict(version=VERSION, mode='software_only', live_dispatch_enabled=False,
        final_live_gate_connected=False, signer_connected=False, production_ready=False,
        shared_symbol_parallel_enabled=False, real_exchange_requests_sent=0)


def _lane(account, symbol):
    return life.digest([account, symbol])


def _number(value):
    return life.number(value, positive=True)


def _sum(fills):
    return sum((_number(x['quantity']) for x in fills.values()), Decimal(0))


def _remaining(trade):
    return _sum(trade['entry_fills']) - _sum(trade['exit_fills'])


def _merge_order_fills(trade, request, oid, rows, at_ms, *, complete):
    """One idempotent quantity reducer for full observations and fill deltas.

    This does not change order finality, request ownership or coverage clocks.
    Callers commit the returned facts and quantity dictionaries together.
    """
    from .filled_quantity_dispatch import requested_order
    p = request['proposal']; expected = requested_order(p['action'])
    prior = trade['orders'].get(oid, {}).get('fills', [])
    fills = {} if complete else {f['fill_id']:deepcopy(f) for f in prior}
    seen = set()
    for fill in rows:
        if (set(fill) != {'fill_id','quantity','price','at_ms'}
                or fill['fill_id'] in seen or type(fill['at_ms']) is not int
                or not request['attempt_at_ms'] <= fill['at_ms'] <= at_ms):
            raise RuntimeError('EXACT_MONOTONIC_FILL_HISTORY_REQUIRED')
        life.ident(fill['fill_id']); _number(fill['quantity']); _number(fill['price'])
        if p['leg'] == 'ENTRY':
            limit = _number(expected['p'])
            if _number(fill['price']) > limit if expected['b'] else _number(fill['price']) < limit:
                raise RuntimeError('ENTRY_FILL_WORSE_THAN_FROZEN_LIMIT')
        if fill['fill_id'] in fills and fills[fill['fill_id']] != fill:
            raise RuntimeError('PREVIOUS_FILL_REMOVED_OR_CHANGED')
        seen.add(fill['fill_id']); fills[fill['fill_id']] = deepcopy(fill)
    if any(fills.get(f['fill_id']) != f for f in prior):
        raise RuntimeError('PREVIOUS_FILL_REMOVED_OR_CHANGED')
    target = trade['entry_fills'] if p['leg'] == 'ENTRY' else trade['exit_fills']
    other = trade['exit_fills'] if p['leg'] == 'ENTRY' else trade['entry_fills']
    for fid, saved in target.items():
        if saved['order_id'] == oid and fills.get(fid) != {k:v for k,v in saved.items() if k!='order_id'}:
            raise RuntimeError('PREVIOUS_FILL_REMOVED_OR_CHANGED')
    if _sum(fills) > _number(expected['s']):
        raise RuntimeError('ORDER_FILLED_QUANTITY_MISMATCH')
    for fid, fill in fills.items():
        full = {**fill, 'order_id':oid}
        if fid in other or fid in target and target[fid] != full:
            raise RuntimeError('PREVIOUS_FILL_REMOVED_OR_CHANGED')
    for fid, fill in fills.items():
        target[fid] = {**deepcopy(fill), 'order_id':oid}
    return list(fills.values())


def _source_active(source, now):
    msg = source['source']
    if contract.entry_retirement_required(msg):
        return False
    deadline = contract.immediate_entry_deadline(msg)
    if deadline is not None and not contract.moment_ms(msg['source_at']) <= now < deadline:
        return False
    if contract.is_approved(msg):
        return (source['entry_permission'] == 'WAITING' and source['cancellation'] is None
            and msg['kind'] == 'ALERT' and msg['source_state'] == 'APPROVED'
            and contract.moment_ms(msg['approved_at']) <= now < contract.moment_ms(msg['expires_at']))
    return (source['entry_permission'] == 'WAITING' and source['cancellation'] is None
        and msg['kind'] != 'CANCEL' and msg['source_state'] == 'PENDING'
        and contract.moment_ms(msg['arm_at']) <= now < contract.moment_ms(msg['valid_until'])
        and (msg['expires_at'] is None or now < contract.moment_ms(msg['expires_at'])))


def _working_entry_active(source, now):
    """Initial delivery freshness is not a lease on an accepted GTC order."""
    if contract.entry_retirement_required(source['source']):
        return False
    deadline = contract.immediate_entry_deadline(source['source'])
    if deadline is not None and now >= deadline:
        return False
    if contract.is_approved(source['source']):
        deadline = contract.pending_entry_deadline(source['source'])
        return (source['cancellation'] is None and source['source']['kind'] == 'ALERT'
            and source['entry_permission'] == 'WAITING'
            and (deadline is None or now < deadline))
    return _source_active(source, now)


def _range(value, msg, now, *, account=None):
    if (not isinstance(value, dict) or value.get('environment') != ('mainnet' if account is None else 'mainnet')
            or value.get('symbol') != msg['symbol'] or value.get('history_complete') is not True
            or value.get('reference_at_ms') != contract.moment_ms(msg['source_at'])
            or not isinstance(value.get('at_ms'), int) or not 0 <= now-value['at_ms'] <= 15000
            or value['at_ms'] < value['reference_at_ms']
            or account is None and value.get('price_source') != msg['policy']['source_price']
            or account is not None and (value.get('account') != account or value.get('price_kind') != 'MARK')):
        raise RuntimeError('AUTHORITATIVE_FRESH_SOURCE_AND_TESTNET_PATHS_REQUIRED')
    low, high, price = (_number(value[k]) for k in ('low', 'high', 'price'))
    if not low <= price <= high:
        raise RuntimeError('INVALID_COMPLETE_PRICE_RANGE')
    return low, high, price


class _Permit:
    """One-second local permit; weight was committed in the aggregate ledger."""
    def __init__(self, clock, at_ms, *, deadline_ms=None):
        self.clock, self.at_ms, self.used = clock, at_ms, False
        self.deadline_ms = deadline_ms

    def validate(self):
        now = self.clock()
        if (self.used or not 0 <= now - self.at_ms <= request_budget.PERMIT_MS
                or self.deadline_ms is not None and now >= self.deadline_ms):
            raise request_budget.BudgetError('TESTNET_REQUEST_BUDGET_PERMIT_EXPIRED')

    def check(self):
        self.validate()
        self.used = True


class IsolatedExecutionRuntime:
    def __init__(self, store, venue, *, mode=None):
        if mode != MODE:
            raise RuntimeError('EXPLICIT_ISOLATED_WORKER_REQUIRED')
        if type(store) not in (ExecutionState, PostgresExecutionState):
            from .hadar_release_state import HadarReadinessState
            if type(store) is not HadarReadinessState or store.journal._ci is not True:
                raise RuntimeError('EXPLICIT_ISOLATED_WORKER_REQUIRED')
        if (getattr(venue, 'domain', None) != 'software'
                or getattr(venue, 'software_only', None) is not True
                or isinstance(venue, wire.TestnetVenue)):
            raise RuntimeError('SOFTWARE_EXCHANGE_REQUIRED_NO_LIVE_ADAPTER')
        self.store, self.venue = store, venue
        store.load()

    def receive(self, messages):
        return self._receive(messages, domain='software', status=readiness())

    @staticmethod
    def _retire_suspended_sources(state, now):
        """Restore durable pauses on startup without inventing source CANCELs."""
        at = moment(contract.iso_ms(now))
        for cid, source in state['sources'].items():
            if retire_suspended_entry(source, now=at):
                state['events'].append(dict(at_ms=now,
                    kind='FORMULA_NEW_ENTRIES_SUSPENDED', occurrence_id=cid))

    @staticmethod
    def _retire_hype_capacity(state, cid, now, *, occupancy_reason=None):
        """The first selected HYPE event cannot wait for its occupied lane.

        Only already owned/unknown activity in this account and symbol is used;
        no research occupancy model or guessed account-wide capacity is added.
        """
        source = state['sources'][cid]; msg = source['source']
        if (not hype_watch.is_hype(msg) or not contract.new_entry_allowed(msg)
                or source['entry_permission'] != 'WAITING' or cid in state['trades']):
            return False
        account = state['routes']['short_account']
        occupied = (occupancy_reason in (shared_market.ENTRY_BLOCK, external.HUMAN,
                external.OCCUPIED, 'LEGACY_PREDECESSOR_NOT_FINAL', 'MARKET_OUTCOME_UNKNOWN')
            or external.managed(state, account, msg['symbol'])
            or any(t['cid'] != cid and t['account'] == account and t['symbol'] == msg['symbol']
                   and t['phase'] not in FINAL for t in state['trades'].values())
            or any(r['proposal']['card_id'] != cid and r['proposal']['account'] == account
                   and r['proposal']['symbol'] == msg['symbol']
                   and external.request_pending(state, r)
                   for r in state['requests'].values()))
        if not occupied:
            return False
        source.update(entry_permission='RETIRED',
            terminal_reason='HYPE_FIRST_EVENT_CAPACITY_REJECTED',
            revision=source['revision'] + 1, updated_at=contract.iso_ms(now))
        state['events'].append(dict(at_ms=now, occurrence_id=cid,
            kind='HYPE_FIRST_EVENT_CAPACITY_REJECTED'))
        return True

    def _receive(self, messages, *, domain, status):
        """Shared transition; public workers choose a fixed persisted domain."""
        now = self.venue.now()
        values = [contract.validate(m) for m in messages]
        def transition(state):
            receipts=[]
            for msg in values:
                cid = msg['occurrence_id']
                source, changed = reduce_source(state['sources'].get(cid), msg,
                    now=contract.iso_ms(now), not_before=contract.iso_ms(state['not_before_ms']), domain=domain)
                if changed:
                    state['sources'][cid] = source
                    if msg['family']=='sol_g65' and cid not in state.setdefault('formula_states',{}):
                        from . import sol_g65_conditional_stop
                        state['formula_states'][cid]=sol_g65_conditional_stop.initialize_from_contract(cid,msg)
                    state['events'].append(dict(at_ms=now, kind='SOURCE_'+msg['kind'], occurrence_id=cid))
                changed = self._retire_hype_capacity(state, cid, now) or changed
                source = state['sources'][cid]
                receipts.append(dict(occurrence_id=cid,revision=source['revision'],status='RECORDED' if changed else 'DUPLICATE',record_only=True,entry_permission=source['entry_permission']))
            return dict(recorded=len(values),receipts=receipts,**status)
        return self.store.mutate_sources(transition, [m['occurrence_id'] for m in values])

    def _snapshot(self, state, snapshot, now, *, orders_only=False):
        required = {'environment','account','symbol','at_ms','history_complete','orders_complete',
                    'position_complete','position_quantity','orders'}
        if (not isinstance(snapshot, dict) or set(snapshot) != required or snapshot['environment'] != 'mainnet'
                or snapshot['account'] not in state['routes'].values()
                or any(snapshot[k] is not True for k in ('history_complete','orders_complete','position_complete'))
                or type(snapshot['at_ms']) is not int or not 0 <= now-snapshot['at_ms'] <= 15000
                or not isinstance(snapshot['orders'], list)):
            raise RuntimeError('FRESH_COMPLETE_ACCOUNT_INVENTORY_REQUIRED')
        lane = _lane(snapshot['account'], snapshot['symbol'])
        prior = state['snapshots'].get(lane)
        if prior and snapshot['at_ms'] < prior['at_ms']:
            raise RuntimeError('EXCHANGE_SNAPSHOT_REGRESSION')
        requests = {r['proposal']['action'].get('orders', [{}])[0].get('c'): r
            for r in state['requests'].values()
            if r['proposal']['action']['type'] == 'order' and r['proposal']['account'] == snapshot['account']
            and r['proposal']['symbol'] == snapshot['symbol'] and not external.request_retired(state,r)}
        for r in state['requests'].values():
            p = r['proposal']
            if not external.request_retired(state,r) and p['action']['type'] == 'batchModify' and p['account'] == snapshot['account'] and p['symbol'] == snapshot['symbol']:
                requests[p['action']['modifies'][0]['order']['c']] = r
        seen, fills_seen = set(), set()
        for row in snapshot['orders']:
            fields = {'oid','cloid','wire_order','status','at_ms','fills'}
            if not isinstance(row, dict) or set(row) != fields or row['oid'] in seen or row['status'] not in TERMINAL | {'OPEN'}:
                raise RuntimeError('EXACT_ORDER_INVENTORY_REQUIRED')
            life.ident(row['oid'], r'[1-9][0-9]{0,19}')
            if int(row['oid']) >= 2**64:
                raise RuntimeError('EXACT_ORDER_INVENTORY_REQUIRED')
            seen.add(row['oid'])
            request = requests.get(row['cloid'])
            if request is None or request['phase'] == 'ABORTED_UNSENT':
                raise RuntimeError('UNOWNED_ORDER_OR_FILL_REQUIRES_RECONCILIATION')
            p = request['proposal']; action = p['action']
            expected = action['orders'][0] if action['type'] == 'order' else action['modifies'][0]['order']
            if (row['wire_order'] != expected or row['at_ms'] < request['attempt_at_ms']
                    or row['at_ms'] > snapshot['at_ms'] or request['observed_oid'] not in (None, row['oid'])):
                raise RuntimeError('ORDER_TERMS_OR_REQUEST_OWNERSHIP_MISMATCH')
            trade = state['trades'][p['card_id']]
            old = trade['orders'].get(row['oid'])
            if old and old['status'] in TERMINAL and row != old:
                raise RuntimeError('TERMINAL_ORDER_CHANGED')
            for fill in row['fills']:
                if fill['fill_id'] in fills_seen:
                    raise RuntimeError('EXACT_MONOTONIC_FILL_HISTORY_REQUIRED')
                fills_seen.add(fill['fill_id'])
            merged = _merge_order_fills(trade, request, row['oid'], row['fills'],
                                        snapshot['at_ms'], complete=True)
            fills = {f['fill_id']:f for f in merged}
            total = _sum(fills)
            if total > _number(expected['s']) or row['status'] == 'FILLED' and total != _number(expected['s']):
                raise RuntimeError('ORDER_FILLED_QUANTITY_MISMATCH')
            if row['status'] == 'REJECTED' and total:
                raise RuntimeError('REJECTED_ORDER_HAS_FILL')
            trade['orders'][row['oid']] = deepcopy(row)
            trade['order_legs'][row['oid']] = p['leg']
            request['phase'], request['observed_oid'] = 'OBSERVED', row['oid']
        for trade in state['trades'].values():
            if trade['account'] != snapshot['account'] or trade['symbol'] != snapshot['symbol']:
                continue
            if trade['phase']=='MANUALLY_CLOSED':
                from .experimental_external_activity import closure_verified
                if not closure_verified(trade):raise RuntimeError('MANUAL_CLOSURE_NOT_VERIFIED')
                continue
            if set(trade['orders'])-seen:
                raise RuntimeError('OWNED_ORDER_MISSING_FROM_COMPLETE_HISTORY')
            if _remaining(trade) < 0:
                raise RuntimeError('EXIT_EXCEEDED_OWNED_QUANTITY_PEER_RISK')
            pending = [r for r in state['requests'].values() if r['proposal']['card_id'] == trade['cid']
                and external.request_pending(state, r)]
            if _remaining(trade) == 0 and trade['orders'] and not pending and all(o['status'] in TERMINAL for o in trade['orders'].values()):
                phase = 'CLOSED' if trade['entry_fills'] else 'CANCELED_WITHOUT_FILL'
                if trade['phase'] != phase:
                    state['events'].append(dict(at_ms=now, kind=phase, occurrence_id=trade['cid']))
                trade['phase'] = phase
            elif trade['entry_fills']:
                trade['phase'] = 'OPEN' if not trade['exit_fills'] else 'PARTIALLY_CLOSED'
        # Cancellation replies never prove terminality; only the exact original OID does.
        for request in state['requests'].values():
            p = request['proposal']
            if not external.request_retired(state,request) and p['action']['type'] == 'cancel' and p['account'] == snapshot['account'] and p['symbol'] == snapshot['symbol']:
                oid = str(p['action']['cancels'][0]['o'])
                observed = next((o for o in snapshot['orders'] if o['oid'] == oid), None)
                if observed and observed['status'] in TERMINAL and snapshot['at_ms'] >= request['attempt_at_ms']:
                    request['phase'], request['observed_oid'] = 'OBSERVED', oid
        if orders_only:
            if not accounts.scoped(state):
                raise RuntimeError('ISOLATED_OWNED_ORDERS_VIEW_REQUIRED')
            # Exact CLOID/OID evidence can settle a known attempt even when
            # manual activity prevents trusting this market's net position.
            return
        expected_position = sum((_remaining(t)*(1 if t['side'] == 'LONG' else -1)
            for t in state['trades'].values() if t['account'] == snapshot['account'] and t['symbol'] == snapshot['symbol']
            and t['phase']!='MANUALLY_CLOSED'), Decimal(0))
        if expected_position != life.number(snapshot['position_quantity'], signed=True):
            raise RuntimeError('POSITION_NOT_RECONCILED_TO_EXACT_OWNED_FILLS')
        self._allocations(state, snapshot, now)
        state['snapshots'][lane] = deepcopy(snapshot)

    def _allocations(self, state, snapshot, now):
        bindings, rows, fills = [], [], []
        for trade in state['trades'].values():
            if (trade['account'] != snapshot['account'] or trade['symbol'] != snapshot['symbol']
                    or not trade['orders'] or trade['phase']=='MANUALLY_CLOSED'):
                continue
            if not any(trade['order_legs'][oid] == 'ENTRY' for oid in trade['orders']):
                raise RuntimeError('OBSERVED_ENTRY_OWNERSHIP_REQUIRED')
            bindings.append(dict(occurrence_id=trade['cid'], account=trade['account'], account_role=trade['role'],
                symbol=trade['symbol'], side=trade['side'], orders=[dict(order_id=oid,kind=trade['order_legs'][oid],
                    quantity=o['wire_order']['s'], reduce_only=o['wire_order']['r']) for oid,o in trade['orders'].items()]))
        if not bindings:
            return
        for o in snapshot['orders']:
            rows.append(dict(order_id=o['oid'],status=o['status'],quantity=o['wire_order']['s'],
                filled_quantity=life.text(sum((_number(f['quantity']) for f in o['fills']),Decimal(0))),
                reduce_only=o['wire_order']['r'],side='BUY' if o['wire_order']['b'] else 'SELL'))
            fills += [{**f,'order_id':o['oid']} for f in o['fills']]
        role = next(r for r, a in state['routes'].items() if a == snapshot['account'])
        scoped = accounts.scoped(state)
        for direction in sorted({binding['account_role'] for binding in bindings} if scoped else {role}):
            group, group_rows, group_fills = bindings, rows, fills
            position = snapshot['position_quantity']
            if scoped:
                # The net position was checked once against all bot fills.
                # Archived/closed opposite-side orders retain their own direction.
                group = [binding for binding in bindings if binding['account_role'] == direction]
                order_ids = {order['order_id'] for binding in group for order in binding['orders']}
                group_rows = [row for row in rows if row['order_id'] in order_ids]
                group_fills = [fill for fill in fills if fill['order_id'] in order_ids]
                amount = sum((_remaining(state['trades'][binding['occurrence_id']])
                              for binding in group), Decimal(0))
                position = life.text(amount if direction == 'long_account' else -amount)
            assessment = experimental_allocations.assess(group, dict(environment='mainnet',
                account=snapshot['account'], account_role=direction, symbol=snapshot['symbol'],
                at_ms=snapshot['at_ms'], history_complete=True, orders_complete=True,
                position_complete=True, position_quantity=position, orders=group_rows,
                fills=group_fills), now_ms=now)
            if assessment['status'] != 'RECONCILED':
                raise RuntimeError('ALLOCATION_RECONCILIATION_FAILED')

    def _proposal(self, state, trade, leg, action, quantity, now, *, operation):
        proposal = dict(version=VERSION,card_id=trade['cid'],account=trade['account'],role=trade['role'],symbol=trade['symbol'],
            leg=leg,operation=operation,quantity=quantity,action=wire.canonical_wire_action(action),
            source_at=trade['source']['source_at'],source_expires_at=trade['source']['expires_at'],
            basis=life.digest(state['snapshots']),observed_at_ms=now)
        if operation == 'ENTRY' and trade.get('entry_risk'):
            proposal['entry_risk'] = deepcopy(trade['entry_risk'])
        if doge.is_doge(trade['source']) or hype_watch.is_hype(trade['source']):
            proposal['source_rule_id'] = trade['source']['rule_id']
            proposal['source_version'] = trade['source']['version']
        return proposal

    def _order(self, state, trade, leg, quantity, price, meta, now, *, old_oid=None):
        index, decimals = wire.asset(meta, trade['symbol'])
        if trade['asset'] != dict(index=index,decimals=decimals):
            raise RuntimeError('CONTRACT_METADATA_CHANGED')
        wire.precise(price,quantity,decimals)
        # Archival must never reuse an earlier CLOID. Keeping the archived
        # prefix also preserves the final-entry replay which removes one
        # not-yet-sent request before reconstructing its exact proposal.
        serial = state.get('archived_request_count', 0) + len(state['requests'])
        identity = [VERSION, trade['cid'], leg, serial, price, quantity]
        if accounts.scoped(state):
            identity.append(trade['account'])
        c = '0x' + life.digest(identity)[:32]
        order = dict(a=index,b=trade['side']=='LONG' if leg=='ENTRY' else trade['side']=='SHORT',p=price,s=quantity,
            r=leg!='ENTRY',t=dict(limit=dict(tif='Ioc' if hype_watch.is_hype(trade['source']) else
                'Gtc' if contract.is_approved(trade['source']) or trade['source']['family'] in ('maxpain','sol_g65') else 'Ioc'))
                if leg=='ENTRY' else dict(trigger=dict(isMarket=leg=='STOP',triggerPx=price,tpsl='sl' if leg=='STOP' else 'tp')),c=c)
        action = dict(type='order',orders=[order],grouping='na') if old_oid is None else dict(type='batchModify',modifies=[dict(oid=int(old_oid),order=order)])
        return self._proposal(state,trade,leg,action,quantity,now,operation='ENTRY' if leg=='ENTRY' else 'CREATE_EXIT' if old_oid is None else 'AMEND_EXIT')

    def _cancel(self,state,trade,oid,now):
        return self._proposal(state,trade,trade['order_legs'][oid],dict(type='cancel',cancels=[dict(a=trade['asset']['index'],o=int(oid))]),'0',now,operation='CANCEL')

    def _mark(self, trade, context, now, *, max_age=15000):
        value=context['marks'][_lane(trade['account'],trade['symbol'])]
        if (not isinstance(value,dict) or set(value)!={'environment','account','symbol','at_ms','mark_price'}
                or value['environment']!='mainnet' or value['account']!=trade['account'] or value['symbol']!=trade['symbol']
                or type(value['at_ms']) is not int or not 0<=now-value['at_ms']<=max_age):
            raise RuntimeError('EXACT_FRESH_TESTNET_MARK_SAMPLE_REQUIRED')
        _number(value['mark_price'])
        return value

    def _conditional(self, trade, context, now):
        family = trade['source']['family']
        if family not in ('r2732','sol_g65'):
            return trade['prices']['stop']
        module = r2732_conditional_stop
        if family == 'sol_g65':
            from . import sol_g65_conditional_stop as module
        if trade['condition'] is None:
            trade['condition'] = module.initialize_from_contract(trade['cid'],trade['source'])
        bars = context.get('bars',{}).get(trade['cid'], [])
        trade['condition'] = module.advance(trade['condition'],bars,now_ms=now,price_source=trade['source']['policy']['source_price'])
        condition = trade['condition']
        if (condition.get('status') in ('OPEN','AWAITING_CLOSED_BAR') and condition.get('outcome') is None
                and condition.get('lock_effective_at_ms') is not None and condition['lock_effective_at_ms'] <= now
                and 0 <= now-condition['cursor_ms']-60000 <= 15000):
            return price_precision.round_price(trade['source']['policy']['locked_stop'],trade['asset']['decimals'])
        return trade['desired_stop']

    def _maintain(self, state, context, now):
        # Imported/recovered shared lanes need a capacity defense even though
        # new shared entries remain disabled. Keep unrelated verified trades
        # moving when one owner's independently executable exits are unsafe.
        for trade in sorted(state['trades'].values(), key=lambda t: t['cid']):
            if accounts.scoped(state) and _lane(trade['account'], trade['symbol']) in state.get('simulation_market_blocks', {}):
                continue
            own = {**state, 'trades': {trade['cid']: trade}}
            proposal = self._maintain_candidate(own, context, now)
            if proposal is None:
                continue
            reason = shared_market.proposal_reason(state, proposal)
            if reason:
                trade['shared_market_blocked_reason'] = reason
                continue
            trade.pop('shared_market_blocked_reason', None)
            return proposal
        return None

    def _maintain_candidate(self, state, context, now):
        for trade in sorted(state['trades'].values(),key=lambda t:t['cid']):
            if trade['phase'] in FINAL:
                continue
            if any(external.request_pending(state, r) and r['proposal']['card_id']==trade['cid'] for r in state['requests'].values()):
                continue
            if doge.is_doge(trade['source']):
                proposal = self._maintain_doge(state, trade, context, now)
                if proposal is not None:
                    return proposal
                continue
            active = [(oid,o) for oid,o in trade['orders'].items() if o['status']=='OPEN']
            remaining = _remaining(trade)
            if hype_watch.timeout_due(trade, now):
                trade['entry_retired_reason'] = 'HYPE_ACTUAL_FILL_HOLDING_DEADLINE'
                for oid, row in active:
                    if trade['order_legs'][oid] == 'ENTRY':
                        return self._cancel(state, trade, oid, now)
                if remaining:
                    # Reuse the sole bounded reducing-IOC path. Its legacy
                    # name does not alter order ownership or quantity checks.
                    proposal = self._doge_ioc(state, trade, context, now,
                        operation='TIME_EXIT', quantity=life.text(remaining))
                    if proposal is not None:
                        return proposal
                    # A partial/exhausted close retains normal native exits.
            if remaining:
                try:
                    trade['desired_stop'] = self._conditional(trade,context,now)
                except (ValueError,KeyError,TypeError):
                    trade['source_condition_error']='SOURCE_CANDLE_RECONCILIATION_REQUIRED'
                    # A source error must not erase the last verified venue stop
                    # or delay initial protection at the original frozen stop.
                # Protect the actually filled quantity before new admissions/cancellations.
                for leg,price in (('STOP',trade['desired_stop']),('TAKE_PROFIT',trade['prices']['take_profit'])):
                    own = [(oid,o) for oid,o in active if trade['order_legs'][oid]==leg]
                    if len(own)>1:
                        raise RuntimeError('MULTIPLE_ACTIVE_EXITS_REQUIRE_RECONCILIATION')
                    if not own or _number(own[0][1]['wire_order']['s'])-sum((_number(f['quantity']) for f in own[0][1]['fills']),Decimal(0)) != remaining or _number(own[0][1]['wire_order']['p']) != _number(price):
                        mark_sample=self._mark(trade,context,now)
                        mark = _number(mark_sample['mark_price'])
                        crossed = mark <= _number(price) if trade['side']=='LONG' and leg=='STOP' or trade['side']=='SHORT' and leg=='TAKE_PROFIT' else mark >= _number(price)
                        if crossed:
                            trade['emergency_reason']='ORIGINAL_EXIT_CROSSED'
                            for oid,o in active:
                                if trade['order_legs'][oid]=='ENTRY':
                                    return self._cancel(state,trade,oid,now)
                            from .emergency_close import close_price, MAX_REQUESTS
                            closes=[r for r in state['requests'].values() if r['proposal']['card_id']==trade['cid'] and r['proposal']['operation']=='EMERGENCY_CLOSE']
                            # A certified unsent attempt or proven rejection has no
                            # OID. It consumes the attempt cap, not a phantom order.
                            wire_closes=[r for r in closes if not (r['phase']=='ABORTED_UNSENT'
                                or r['phase']=='OBSERVED' and r.get('terminal_state')=='REJECTED_NO_ORDER'
                                and r.get('observed_oid') is None)]
                            if len(closes)>=MAX_REQUESTS or any(r['phase']!='OBSERVED' or trade['orders'].get(r['observed_oid'],{}).get('status') not in TERMINAL for r in wire_closes):
                                trade['emergency_reason']='EMERGENCY_CLOSE_RECONCILIATION_OR_LIMIT_REQUIRED'
                                continue
                            mark_sample=self._mark(trade,context,now,max_age=5000)
                            px=close_price(mark_sample['mark_price'],trade['asset']['decimals'],buy=trade['side']=='SHORT')
                            order=dict(a=trade['asset']['index'],b=trade['side']=='SHORT',p=px,s=life.text(remaining),r=True,
                                t=dict(limit=dict(tif='Ioc')),c='0x'+life.digest([VERSION,trade['cid'],'EMERGENCY_CLOSE',len(closes)])[:32])
                            result=self._proposal(state,trade,'STOP',dict(type='order',orders=[order],grouping='na'),life.text(remaining),now,operation='EMERGENCY_CLOSE')
                            result['sample']=dict(mark_price=mark_sample['mark_price'],at_ms=mark_sample['at_ms'])
                            return result
                        return self._order(state,trade,leg,life.text(remaining),price,context['metadata'],now,old_oid=own[0][0] if own else None)
            source = state['sources'][trade['cid']]
            retire = not _working_entry_active(source,now) or bool(trade['exit_fills'])
            if contract.entry_retirement_required(trade['source']):
                trade['entry_retired_reason'] = 'FORMULA_NEW_ENTRIES_SUSPENDED'
            if (not contract.entry_retirement_required(trade['source'])
                    and any(trade['order_legs'][oid]=='ENTRY' for oid,o in active)):
                mark=_number(self._mark(trade,context,now)['mark_price'])
                msg=trade['source']
                if contract.is_approved(msg) and not entry_mark_allowed(msg, trade['prices'], mark):
                    trade['entry_retired_reason']='APPROVED_ALERT_EXIT_ALREADY_REACHED'
                if msg['family']=='maxpain' and (mark>=_number(msg['original_target']) if msg['side']=='LONG' else mark<=_number(msg['original_target'])):
                    trade['entry_retired_reason']='TESTNET_TARGET_SAFETY_CANCEL_REMAINDER'
                if msg['family']=='sol_g65' and not contract.is_approved(msg) and mark<=_number(msg['policy']['pending_cancel_price']):
                    trade['entry_retired_reason']='TESTNET_PENDING_CANCEL_BARRIER'
                retire=retire or trade.get('entry_retired_reason') is not None
            for oid,o in active:
                if (trade['order_legs'][oid]=='ENTRY' and retire) or (remaining==0 and trade['order_legs'][oid]!='ENTRY'):
                    return self._cancel(state,trade,oid,now)
        return None

    def _doge_ioc(self, state, trade, context, now, *, operation, quantity, price=None):
        """One bounded, durably claimed reducing attempt; never replay unknowns."""
        from .emergency_close import close_price, MAX_REQUESTS
        attempts = [r for r in state['requests'].values()
                    if r['proposal']['card_id'] == trade['cid']
                    and r['proposal']['operation'] == operation]
        if len(attempts) >= MAX_REQUESTS:
            trade['exit_attempt_limit_reason'] = operation + '_RECONCILIATION_OR_LIMIT_REQUIRED'
            return None
        for request in attempts:
            if request['phase'] == 'ABORTED_UNSENT' or (request['phase'] == 'OBSERVED'
                    and request.get('terminal_state') == 'REJECTED_NO_ORDER'
                    and request.get('observed_oid') is None):
                continue
            if (request['phase'] != 'OBSERVED'
                    or trade['orders'].get(request['observed_oid'], {}).get('status') not in TERMINAL):
                return None
        sample = self._mark(trade, context, now, max_age=5000)
        # A late partial TP keeps its exact frozen profit limit. Timeout/full
        # safety closes use the established bounded marketable IOC price.
        px = price or close_price(sample['mark_price'], trade['asset']['decimals'],
                                  buy=trade['side'] == 'SHORT')
        leg = 'TAKE_PROFIT' if operation == 'PARTIAL_TAKE' else 'STOP'
        order = dict(a=trade['asset']['index'], b=trade['side']=='SHORT', p=px,
            s=quantity, r=True, t=dict(limit=dict(tif='Ioc')),
            c='0x'+life.digest([VERSION,trade['cid'],operation,len(attempts)])[:32])
        result = self._proposal(state, trade, leg,
            dict(type='order',orders=[order],grouping='na'), quantity, now, operation=operation)
        result['sample'] = dict(mark_price=sample['mark_price'], at_ms=sample['at_ms'])
        return result

    def _maintain_doge(self, state, trade, context, now):
        active = [(oid, row) for oid, row in trade['orders'].items() if row['status']=='OPEN']
        entries = [(oid, row) for oid, row in active if trade['order_legs'][oid]=='ENTRY']
        remaining = _remaining(trade)
        if doge.timeout_due(trade['source'], now):
            trade['entry_retired_reason'] = 'DOGE_HOLDING_DEADLINE'
            if entries:
                return self._cancel(state, trade, entries[0][0], now)
            if remaining:
                proposal = self._doge_ioc(state, trade, context, now, operation='TIME_EXIT',
                                          quantity=life.text(remaining))
                if proposal is not None:
                    return proposal
                # A bounded close can finish only part of the position. Once
                # every attempt is terminal, retain/resize native protection
                # for that proven remainder even if the IOC cap is exhausted.
                # An observed but still-working IOC remains reconciliation-only.
                if any(row['wire_order']['t']==dict(limit=dict(tif='Ioc'))
                       for oid, row in active):
                    return None
        if remaining:
            # No stop lock for this formula. Both native targets together own
            # exactly the remaining filled quantity; the stop covers all of it.
            trade['desired_stop'] = trade['prices']['stop']
            wanted = doge.desired_orders(trade)
            desired_takes = {Decimal(price) for leg, price, quantity in wanted if leg=='TAKE_PROFIT'}
            for oid, row in active:
                if (trade['order_legs'][oid]=='TAKE_PROFIT'
                        and Decimal(row['wire_order']['p']) not in desired_takes):
                    return self._cancel(state, trade, oid, now)
            for leg, price, quantity in wanted:
                own = [(oid, row) for oid, row in active if trade['order_legs'][oid]==leg
                       and (leg=='STOP' or Decimal(row['wire_order']['p'])==Decimal(price))]
                if len(own)>1:
                    raise RuntimeError('MULTIPLE_ACTIVE_EXITS_REQUIRE_RECONCILIATION')
                if (own and _number(own[0][1]['wire_order']['s'])
                        - sum((_number(f['quantity']) for f in own[0][1]['fills']), Decimal(0)) == Decimal(quantity)
                        and _number(own[0][1]['wire_order']['p']) == Decimal(price)):
                    continue
                sample = self._mark(trade, context, now)
                mark = Decimal(sample['mark_price'])
                stop, final = (Decimal(trade['prices'][key]) for key in ('stop','take_profit'))
                full_crossed = (mark<=stop or mark>=final) if trade['side']=='LONG' else (mark>=stop or mark<=final)
                if full_crossed:
                    trade['emergency_reason'] = 'ORIGINAL_EXIT_CROSSED'
                    if entries:
                        return self._cancel(state, trade, entries[0][0], now)
                    return self._doge_ioc(state, trade, context, now, operation='EMERGENCY_CLOSE',
                                          quantity=life.text(remaining))
                partial_crossed = (leg=='TAKE_PROFIT' and Decimal(price)!=final
                                   and (mark>=Decimal(price) if trade['side']=='LONG' else mark<=Decimal(price)))
                if partial_crossed:
                    if entries:
                        trade['entry_retired_reason'] = 'DOGE_PARTIAL_TARGET_REACHED'
                        return self._cancel(state, trade, entries[0][0], now)
                    if own:
                        return self._cancel(state, trade, own[0][0], now)
                    proposal = self._doge_ioc(state, trade, context, now, operation='PARTIAL_TAKE',
                                              quantity=quantity, price=price)
                    if proposal is not None:
                        return proposal
                    # The partial-target retry cap must not starve the other
                    # frozen target or entry retirement. Unknown requests are
                    # already fenced before this maintenance method runs.
                    continue
                return self._order(state, trade, leg, quantity, price, context['metadata'], now,
                                   old_oid=own[0][0] if own else None)
        source = state['sources'][trade['cid']]
        retire = (not _working_entry_active(source, now) or bool(trade['exit_fills'])
                  or trade.get('entry_retired_reason') is not None)
        if entries and not retire:
            mark = Decimal(self._mark(trade, context, now)['mark_price'])
            low, high = sorted(Decimal(trade['prices'][key]) for key in ('stop','take_profit'))
            retire = not low < mark < high
            if retire:
                trade['entry_retired_reason'] = 'APPROVED_ALERT_EXIT_ALREADY_REACHED'
        for oid, row in active:
            if (trade['order_legs'][oid]=='ENTRY' and retire
                    or remaining==0 and trade['order_legs'][oid]!='ENTRY'):
                return self._cancel(state, trade, oid, now)
        return None

    _r2732_initial = staticmethod(r2732_entry.initial)
    _r2732_admission = staticmethod(r2732_entry.entry_admission)

    def _scoped_risk(self, state, source):
        return accounts.risk_snapshot(state, source)

    def _admit(self, state, cid, context, now, *, risk_snapshot=None):
        source = state['sources'][cid]; msg = source['source']
        if contract.entry_retirement_required(msg):
            return None
        if not _source_active(source,now) or cid in state['trades'] or cid in state.get('source_condition_errors',{}):
            return None
        if msg['family']=='sol_g65' and not contract.is_approved(msg):
            condition=state.get('formula_states',{}).get(cid)
            if (condition is None or condition['phase']!='PENDING' or condition['outcome'] is not None
                    or condition['status'] in ('PRICE_GAP','AMBIGUOUS','EXIT_RECONCILIATION_REQUIRED')):
                return None
        role = 'long_account' if msg['side']=='LONG' else 'short_account'; account=state['routes'][role]
        scoped = accounts.scoped(state)
        if scoped and not accounts.allows(state, msg):
            state.setdefault('entry_blocked', {})[cid] = 'FORMULA_NOT_ALLOWED_FOR_ACCOUNT'
            return None
        if scoped:
            reason = state.get('simulation_market_blocks', {}).get(_lane(account, msg['symbol']))
            if reason:
                state.setdefault('entry_blocked', {})[cid] = reason
                return None
        release_reason = external.entry_reason(state, account, msg)
        if release_reason:
            state.setdefault('entry_blocked', {})[cid] = release_reason
            return None
        peers = [t for t in state['trades'].values() if t['account']==account and t['phase'] not in FINAL]
        if any(t['symbol']==msg['symbol'] for t in peers):
            state.setdefault('entry_blocked', {})[cid] = shared_market.ENTRY_BLOCK
            return None  # Net-position exchange cannot guarantee independent OCO.
        if state.get('entry_blocked', {}).get(cid) == shared_market.ENTRY_BLOCK:
            state['entry_blocked'].pop(cid)
        if msg['family'] in ('r2732','hype_row71205','sol_g65') and any(t['source']['family']==msg['family'] for t in peers):
            return None
        lane = _lane(account,msg['symbol'])
        if (lane not in state['snapshots'] or not 0<=now-state['snapshots'][lane]['at_ms']<=15000
                or life.number(state['snapshots'][lane]['position_quantity'],signed=True)!=0):
            raise RuntimeError('EMPTY_OWNED_MARKET_EVIDENCE_REQUIRED')
        approved = contract.is_approved(msg)
        entry_risk = None
        risk_budget = budget()
        if scoped:
            from .formula_accounting import validate_risk
            entry_risk = self._scoped_risk(state, msg)
            risk_budget = validate_risk(entry_risk, msg['rule_id'])
        elif approved and state.get('domain') == 'mainnet':
            from . import formula_accounting as accounting
            if risk_snapshot is not None:
                accounting.require_live_allocation(msg['rule_id'], allocation=state.get(
                    'formula_accounting', {}).get('allocations', {}).get(msg['rule_id']), routes=state['routes'])
                entry_risk=deepcopy(risk_snapshot)
            else:
                entry_risk=accounting.risk_for(state,msg,context=context,now_ms=now)
            risk_budget = accounting.validate_risk(entry_risk, msg['rule_id'])
        if approved:
            mark = _number(self._mark(dict(account=account,symbol=msg['symbol']),context,now)['mark_price'])
        else:
            paths = context['ranges'][cid]
            slo,shi,smark = _range(paths['source'],msg,now)
            dlo,dhi,mark = _range(paths['testnet'],msg,now,account=account)
        metadata=context['metadata']; index,decimals=wire.asset(metadata,msg['symbol'])
        from .experimental_execution_prices import require_entry_mark
        prepared=require_entry_mark(msg,metadata,mark); p=prepared['execution']
        prices={k:p[k] for k in ('entry','stop','take_profit')}
        entry,stop,take=(_number(prices[k]) for k in ('entry','stop','take_profit'))
        if approved:
            # The producer's approved alert owns formula admission. Do not run
            # another touch/overlap search, or request a pre-touch MARK history.
            step=Decimal(1).scaleb(-decimals)
            with localcontext() as ctx:
                ctx.prec = 60
                quantity=life.text((risk_budget/abs(entry-stop)/step).to_integral_value(rounding=ROUND_DOWN)*step)
        elif msg['family']=='r2732':
            rs=self._r2732_initial({k:dict(account=a) for k,a in state['routes'].items()},not_before_ms=state['not_before_ms'])
            relevant={k:s for k,s in state['sources'].items() if s['source']['family']=='r2732'}
            rs['records']={k:dict(source_record=deepcopy(s),request=None) for k,s in relevant.items()}
            rs['latest_source_ms']=max(contract.moment_ms(s['source']['source_at']) for s in relevant.values())
            owned=dict(environment='mainnet',account=account,account_role=role,at_ms=now,complete=True,unresolved_request=False,
                occurrences=[dict(occurrence_id=t['cid'],request_id=t['entry_request'],family=t['source']['family'],symbol=t['symbol'],phase=t['phase'],
                    remaining_quantity=life.text(_remaining(t)),working_orders=any(o['status']=='OPEN' for o in t['orders'].values())) for t in peers])
            rp=self._r2732_admission(rs,cid,metadata,paths['testnet'],paths['source'],owned,now_ms=now)
            quantity=rp['quantity']
        else:
            # Both producer and testnet paths must still precede this occurrence's barriers.
            if msg['side']=='LONG':
                consumed=shi>=_number(msg['original_target'] if msg['family']=='maxpain' else msg['take_profit']) or slo<=_number(msg['entry'])
            else:
                consumed=slo<=_number(msg['original_target'] if msg['family']=='maxpain' else msg['take_profit']) or shi>=_number(msg['entry'])
            if msg['family']=='maxpain':
                if consumed or (mark<=entry if msg['side']=='LONG' else mark>=entry):
                    raise RuntimeError('PROSPECTIVE_ENTRY_ALREADY_CONSUMED')
                peers_source=[s['source'] for k,s in state['sources'].items() if k!=cid and s['source']['rule_id']==msg['rule_id']
                    and (k in state['trades'] and state['trades'][k]['phase'] not in FINAL)]
                if maxpain_execution.overlap_admission(msg,peers_source)!='FORMULA_OVERLAP_ALLOWED':
                    raise RuntimeError('FORMULA_OVERLAP_NOT_ALLOWED')
            elif msg['family']=='sol_g65':
                if (shi>=_number(msg['entry']) or slo<=_number(msg['policy']['pending_cancel_price'])
                        or dhi>=entry or mark>=entry):
                    raise RuntimeError('G65_PENDING_ENTRY_OR_CANCEL_ALREADY_CONSUMED')
            elif msg['family']=='hype_row71205':
                reference=contract.moment_ms(msg['source_at'])
                if not reference<=now<contract.moment_ms(msg['expires_at']) or shi>=_number(msg['stop']) or slo<=_number(msg['take_profit']) or dhi>=stop or dlo<=take:
                    raise RuntimeError('HYPE_ORIGINAL_ENTRY_WINDOW_CONSUMED')
            else:
                raise RuntimeError('APPROVED_FORMULA_ADAPTER_REQUIRED')
            step=Decimal(1).scaleb(-decimals)
            quantity=life.text((budget()/abs(entry-stop)/step).to_integral_value(rounding=ROUND_DOWN)*step)
        if Decimal(quantity) <= 0:
            if scoped:
                state.setdefault('entry_blocked', {})[cid] = 'BELOW_VENUE_MINIMUM_NOTIONAL'
                return None
            raise RuntimeError('OUTSIDE_LAB_SIZE_BOUNDS')
        if _number(quantity)*abs(entry-stop)>risk_budget:
            raise RuntimeError('CURRENT_RISK_BUDGET_EXCEEDED')
        account_check=context['entry_accounts'][cid]
        if (account_check.get('account')!=account or type(account_check.get('at_ms')) is not int
                or not 0<=now-account_check['at_ms']<=15000
                or any(type(account_check.get(field,account_check['at_ms'])) is not int
                    or not 0<=now-account_check.get(field,account_check['at_ms'])<limit
                    for field,limit in (('signer_at_ms',300000),('allowance_at_ms',60000)))
                or type(account_check.get('action_headroom')) is not int
                or account_check['action_headroom']<roles.ENTRY_ACTION_HEADROOM):
            raise RuntimeError('FRESH_EXACT_ENTRY_ACCOUNT_REQUIRED')
        life.address(account_check.get('agent'))
        if scoped:
            reason = accounts.collateral_reason(context, account_check, msg['symbol'],
                quantity=_number(quantity), entry=entry, mark=mark)
            if reason:
                state.setdefault('entry_blocked', {})[cid] = reason
                return None
            state.get('entry_blocked', {}).pop(cid, None)
        if not Decimal(10)<=_number(quantity)*entry<=Decimal(5000):
            raise RuntimeError('OUTSIDE_LAB_SIZE_BOUNDS')
        if _number(quantity)*mark>Decimal(5000):
            raise RuntimeError('MARK_NOTIONAL_EXCEEDS_LAB_CAP')
        trade=dict(cid=cid,source=deepcopy(msg),account=account,role=role,symbol=msg['symbol'],side=msg['side'],
            quantity=quantity,prices=prices,asset=dict(index=index,decimals=decimals),phase='OUTCOME_UNKNOWN',
            orders={},order_legs={},entry_fills={},exit_fills={},entry_request=None,condition=None,desired_stop=prices['stop'])
        if approved:
            trade['execution_audit'] = dict(approved_at=msg['approved_at'],
                received_at=source['created_at'], entry_decision_at_ms=now,
                prices=deepcopy(prepared['audit']))
            if hype_watch.is_hype(msg):
                trade['execution_audit'].update(entry_mode='NEXT_FULL_MINUTE_IOC',
                    research_reference_at_ms=contract.moment_ms(msg['source_at']),
                    original_entry_deadline_ms=contract.immediate_entry_deadline(msg),
                    holding_clock='FIRST_ACTUAL_ENTRY_FILL',
                    holding_time_limit_ms=contract.position_holding_limit_ms(msg))
        if scoped:
            trade['simulation_risk'] = entry_risk
        elif entry_risk is not None:
            trade['entry_risk'] = entry_risk
        if doge.is_doge(msg):
            doge.partial_price(msg, decimals)
            step = Decimal(1).scaleb(-decimals)
            partial = (_number(quantity)*Decimal('.75')/step).to_integral_value(rounding=ROUND_DOWN)*step
            if partial <= 0 or partial >= _number(quantity):
                raise RuntimeError('DOGE_SPLIT_QUANTITY_UNREPRESENTABLE')
        # Reuse the independent current-risk defense with the same frozen terms.
        bracket=[]
        for leg,price in (('ENTRY',prices['entry']),('STOP',prices['stop']),('TAKE_PROFIT',prices['take_profit'])):
            order=self._order(state,trade,leg,quantity,price,metadata,now)['action']['orders'][0]
            if leg=='ENTRY':order['t']={'limit':{'tif':'Gtc'}}
            bracket.append(order)
        assert_new_entry_budget(dict(type='order',orders=bracket,grouping='normalTpsl'), formula_risk=entry_risk)
        state['trades'][cid]=trade
        return self._order(state,trade,'ENTRY',quantity,prices['entry'],metadata,now)

    def _reserve(self,state,proposal,now):
        from .experimental_shared_market import proposal_reason
        reason=proposal_reason(state,proposal)
        if reason:
            raise RuntimeError(reason)
        weight=request_budget.request_weight('/exchange',dict(action=proposal['action']))
        state['budget']=[x for x in state['budget'] if now-x['at_ms']<request_budget.WINDOW_MS]
        ceiling=request_budget.BACKGROUND_LIMIT if proposal['leg']=='ENTRY' and proposal['operation']=='ENTRY' else request_budget.LIMIT
        if sum(x['weight'] for x in state['budget'])+weight>ceiling:
            raise request_budget.BudgetError('TESTNET_REQUEST_BUDGET_EXHAUSTED')
        nonce=max(now,state.get('last_nonce',0)+1)
        if nonce>now+1000:
            raise RuntimeError('DURABLE_NONCE_WINDOW_EXHAUSTED_DEFER')
        state['last_nonce']=nonce
        rid=life.digest([VERSION,proposal,state.get('archived_request_count',0)+len(state['requests']),now])
        request=dict(request_id=rid,domain=state['domain'],bucket=_lane(proposal['account'],proposal['symbol']),proposal=proposal,
            nonce=nonce,attempt_at_ms=now,prepared_at_ms=now,attempts=1,phase='OUTCOME_UNKNOWN',reply=None,observed_oid=None)
        state['requests'][rid]=request
        state['budget'].append(dict(at_ms=now,weight=weight))
        if proposal['operation']=='ENTRY':state['trades'][proposal['card_id']]['entry_request']=rid
        state['events'].append(dict(at_ms=now,kind='ATTEMPT_COMMITTED',request_id=rid,occurrence_id=proposal['card_id']))
        return request

    def report(self):
        from .experimental_execution_reporting import project
        report=project(self.store.load())
        report['history_maintenance_error']=getattr(self,'_history_maintenance_error',None)
        return report

    def _compact_history(self):
        """Optional maintenance must not stop supervision of owned positions.

        A classified maintenance-only outage may defer compaction while a
        fresh verified live journal has room for new work. Corruption, unknown
        failures and capacity pressure still close admissions.
        """
        try:
            result=self.store.compact_history(now_ms=self.venue.now())
        except Exception as exc:
            from .experimental_execution_archive import maintenance_readiness
            status = maintenance_readiness(self.store, exc)
            self._history_maintenance_error=status['status']
            return status['entries_allowed']
        if result.get('status')=='HISTORY_RECORD_CAPACITY_REVIEW_REQUIRED':
            self._history_maintenance_error='HISTORY_RECORD_CAPACITY_REVIEW_REQUIRED'
            return False
        self._history_maintenance_error=None
        return True

    def history_report(self, *, after='', limit=100):
        """Read one cold-history page without rehydrating execution state."""
        from .experimental_execution_reporting import project_history
        return project_history(self.store.history_page(after=after, limit=limit),
                               domain=self.store.domain)

    def trade_card(self, occurrence_id, *, after_update_revision=0, update_limit=100):
        """One durable card, whether active or archived; no exchange reads."""
        return self.store.trade_card(occurrence_id,
            after_update_revision=after_update_revision, update_limit=update_limit)

    def _cycle_proposal(self, state, context, now, *, entries_enabled):
        """Pure shared lifecycle transition; no database or network calls."""
        if context.get('basis_revision')!=state['revision']:
            raise RuntimeError('CONCURRENT_OBSERVATION_RELOAD_REQUIRED')
        self._retire_suspended_sources(state, now)
        for cid in state['sources']:
            self._retire_hype_capacity(state, cid, now)
        if accounts.scoped(state):
            for cid, item in state['sources'].items():
                message = item['source']
                if (item['entry_permission'] == 'WAITING' and cid not in state['trades']
                        and contract.is_approved(message)
                        and now >= contract.moment_ms(message['expires_at'])):
                    item.update(entry_permission='RETIRED', terminal_reason='ENTRY_WINDOW_EXPIRED',
                                revision=item['revision'] + 1, updated_at=contract.iso_ms(now))
                    state['events'].append(dict(kind='ENTRY_WINDOW_EXPIRED', at_ms=now,
                                                occurrence_id=cid))
            state['simulation_market_blocks'] = dict(context.get('unverified_lanes', {}))
            for snapshot in accounts.inventory(state, context, now):
                lane = _lane(snapshot['account'], snapshot['symbol'])
                if lane in state['simulation_market_blocks']:
                    continue
                view, reason = accounts.market_view(state, snapshot)
                if reason:
                    state['simulation_market_blocks'][lane] = reason
                if view is not None:
                    self._snapshot(state, view, now, orders_only=reason is not None)
        else:
            if (context.get('inventory_complete') is not True or context.get('inventory_accounts')!=sorted(state['routes'].values())
                    or type(context.get('inventory_at_ms')) is not int or not 0<=now-context['inventory_at_ms']<=15000):
                raise RuntimeError('COMPLETE_FRESH_TWO_ACCOUNT_INVENTORY_REQUIRED')
            for snapshot in context['snapshots']:
                self._snapshot(state, snapshot, now)
        needed={_lane(t['account'],t['symbol']) for t in state['trades'].values() if t['phase'] not in FINAL}
        observed={_lane(s['account'],s['symbol']) for s in context['snapshots']}
        if not needed<=observed:
            raise RuntimeError('FULL_ACTIVE_INVENTORY_REQUIRED')
        for cid,condition in state.get('formula_states',{}).items():
            from . import sol_g65_conditional_stop
            try:
                condition=sol_g65_conditional_stop.advance(condition,context.get('bars',{}).get(cid,[]),now_ms=now,price_source=state['sources'][cid]['source']['policy']['source_price'])
                state.setdefault('source_condition_errors',{}).pop(cid,None)
            except (ValueError,KeyError,TypeError):
                state.setdefault('source_condition_errors',{})[cid]='SOURCE_CANDLE_RECONCILIATION_REQUIRED'
            state['formula_states'][cid]=condition
            if cid in state['trades']:state['trades'][cid]['condition']=deepcopy(condition)
        self._reconcile_rejections(state, context, now)
        proposal=self._maintain(state,context,now)
        unknown=any(external.request_pending(state, r) for r in state['requests'].values())
        if proposal is None and entries_enabled and not unknown:
            for cid in sorted(state['sources'],key=lambda k:(state['sources'][k]['source']['source_at'],k)):
                proposal=self._admit(state,cid,context,now)
                if proposal is not None:break
        return proposal

    def _reconcile_rejections(self, state, context, now):
        """A venue with definitive rejection observations may settle them here."""

    def _transport_admission(self, request, *, decision_at_ms, deadline_ms):
        permit = _Permit(self.venue.now, decision_at_ms, deadline_ms=deadline_ms)
        admission = wire.TransportAdmission(request['proposal'], permit)
        admission.bind(request)
        return admission

    def run_once(self, *, entries_enabled=True):
        """One observed cycle; entry halt never disables existing protection."""
        history_ok=self._compact_history()
        before=self.store.load()
        scoped = accounts.scoped(before)
        try:
            context = self._collect(before)
        except accounts.ObservationUnavailable:
            if not scoped:
                raise
            return dict(status='WAITING_FOR_FRESH_ACCOUNT_OBSERVATION', **readiness())
        now=self.venue.now(); life.moment(now)
        def transition(state):
            proposal=self._cycle_proposal(state,context,now,entries_enabled=entries_enabled and history_ok)
            return self._reserve(state,proposal,now) if proposal else None
        try:
            request = self.store.mutate(transition)
        except accounts.ObservationUnavailable:
            if not scoped:
                raise
            return dict(status='WAITING_FOR_FRESH_ACCOUNT_OBSERVATION', **readiness())
        if request is None:
            return dict(status='OBSERVED_NO_ACTION',**readiness())
        # Final local source check after commit; canceled or stale entries are
        # definitely unsent, with their tombstone retained across restart.
        scoped_entry = scoped and request['proposal']['operation'] == 'ENTRY'
        if scoped_entry:
            stopped = self._final_entry_gate(request)
            if stopped:
                return dict(status=stopped, **readiness())
        else:
            def final_check(state):
                current=state['requests'][request['request_id']]
                if current!=request:raise RuntimeError('EXACT_DURABLE_ATTEMPT_REQUIRED')
                if 'operational_retirement' in current:raise RuntimeError('OPERATIONALLY_RETIRED_REQUEST_NO_SEND')
                if (request['proposal']['operation'] == 'ENTRY'
                        and not _source_active(state['sources'][request['proposal']['card_id']], self.venue.now())):
                    current['phase']='ABORTED_UNSENT'
                    state['trades'][request['proposal']['card_id']]['phase']='CANCELED_WITHOUT_FILL'
                    return False
                return True
            if not self.store.mutate(final_check):
                return dict(status='CANCELED_BEFORE_TRANSPORT', **readiness())
        deadline = contract.moment_ms(request['proposal']['source_expires_at']) if scoped_entry else None
        admission = self._transport_admission(request, decision_at_ms=now, deadline_ms=deadline)
        try:
            reply=wire.send_admitted(self.venue,request,admission)
        except Exception as exc:
            if scoped and isinstance(exc, wire.DefinitelyUnsent) and exc.matches(request):
                def abort(state):
                    current = state['requests'][request['request_id']]
                    if not self._certified_current(current, request, exc):
                        raise RuntimeError('EXACT_DURABLE_ATTEMPT_REQUIRED')
                    if scoped_entry:
                        self._abort_scoped_entry(state, current, exc.reason)
                    else:
                        current.update(phase='ABORTED_UNSENT', certified_unsent=True,
                                       unsent_reason=exc.reason)
                        state['events'].append(dict(kind='ABORTED_UNSENT',
                            request_id=current['request_id'], occurrence_id=current['proposal']['card_id'],
                            at_ms=self.venue.now(), reason=exc.reason))
                self.store.mutate(abort)
                return dict(status='CANCELED_BEFORE_TRANSPORT', **readiness())
            # Uncertain outcome, including lost reply: preserve committed request.
            return dict(status='OUTCOME_UNKNOWN_RECONCILIATION_REQUIRED',**readiness())
        def receipt(state):
            current=state['requests'][request['request_id']]
            if current['phase']=='OUTCOME_UNKNOWN':current['reply']=deepcopy(reply)
        self.store.mutate(receipt)
        return dict(status='SOFTWARE_ATTEMPT_RECORDED_AWAITING_OBSERVATION',operation=request['proposal']['operation'],**readiness())

    def _final_entry_gate(self, request):
        """Existing single final observation for all other scoped adapters."""
        context = None
        try:
            context = self._collect(self.store.load())
        except accounts.ObservationUnavailable:
            pass
        def final_check(state):
            current = state['requests'][request['request_id']]
            if current != request:
                raise RuntimeError('EXACT_DURABLE_ATTEMPT_REQUIRED')
            if 'operational_retirement' in current:
                raise RuntimeError('OPERATIONALLY_RETIRED_REQUEST_NO_SEND')
            reason = self._scoped_entry_block(state, current, context)
            if reason:
                self._abort_scoped_entry(state, current, reason)
                return 'CANCELED_BEFORE_TRANSPORT'
            return None
        return self.store.mutate(final_check)

    def _certified_current(self, current, request, certificate):
        return current == request

    def _collect(self, state):
        try:
            context = self.venue.collect(deepcopy(state))
        except Exception as exc:
            if accounts.scoped(state) and getattr(exc, 'http_status', None) == 429:
                raise accounts.ObservationUnavailable('WAITING_FOR_FRESH_ACCOUNT_OBSERVATION') from None
            raise
        return self.store.strip_archived_orders(context)

    def _abort_scoped_entry(self, state, request, reason):
        cid = request['proposal']['card_id']
        request.update(phase='ABORTED_UNSENT', certified_unsent=True, unsent_reason=reason)
        del state['trades'][cid]
        state.setdefault('entry_blocked', {})[cid] = reason
        state['events'].append(dict(kind='ABORTED_UNSENT', occurrence_id=cid,
            at_ms=self.venue.now(), request_id=request['request_id'], reason=reason))

    def _scoped_entry_block(self, state, request, context, *, detailed=False, read_failure=None):
        """Check the original permission and fresh venue facts before any I/O."""
        from . import experimental_execution_dispatch as boundary
        proposal = request['proposal']
        cid = proposal['card_id']
        current = state['sources'][cid]
        source = current['source']
        now = self.venue.now()
        if not accounts.allows(state, source):
            return 'FORMULA_NOT_ALLOWED_FOR_ACCOUNT'
        if not _source_active(current, now):
            return 'SOURCE_NOT_ACTIVE_AT_TRANSPORT'
        generic = 'WAITING_FOR_FRESH_ACCOUNT_OBSERVATION'
        if context is None:
            return (read_failure or 'HADAR_ACCOUNT_OBSERVATION_MISSING') if detailed else generic
        if context.get('basis_revision') != state['revision']:
            return 'HADAR_INTERNAL_REVISION_CHANGED' if detailed else generic
        try:
            snapshots = accounts.inventory(state, context, now)
        except accounts.ObservationUnavailable as exc:
            return exc.reason if detailed else generic
        if (request.get('domain') != state['domain'] or
                state['routes'].get(proposal['role']) != proposal['account']):
            return 'SIMULATION_ENTRY_ACCOUNT_MISMATCH'
        blocked = context.get('unverified_lanes', {}).get(_lane(proposal['account'], proposal['symbol']))
        if blocked:
            if detailed:
                return context.get('lane_observation_errors', {}).get(
                    _lane(proposal['account'], proposal['symbol']), blocked)
            return blocked
        snapshot = next(item for item in snapshots if item['symbol'] == source['symbol'])
        view, reason = accounts.market_view(state, snapshot)
        if reason:
            return reason
        if life.number(view['position_quantity'], signed=True) or any(
                order['status'] == 'OPEN' for order in view['orders']):
            return 'MARKET_NOT_EMPTY_AT_TRANSPORT'
        evidence = context['entry_accounts'].get(cid, {})
        if not evidence or type(evidence.get('at_ms')) is not int:
            return 'HADAR_ENTRY_EVIDENCE_MISSING' if detailed else generic
        if evidence.get('account') != proposal['account']:
            return 'HADAR_ENTRY_EVIDENCE_ACCOUNT_MISMATCH' if detailed else generic
        if not 0 <= now - evidence['at_ms'] <= accounts.FRESH_MS:
            return 'HADAR_ACCOUNT_OBSERVATION_STALE' if detailed else generic
        if type(evidence.get('action_headroom')) is not int:
            return 'ENTRY_ACTION_CAPACITY_NOT_VERIFIED' if detailed else generic
        if evidence['action_headroom'] < roles.ENTRY_ACTION_HEADROOM:
            return 'ENTRY_ACTION_HEADROOM_INSUFFICIENT' if detailed else generic
        if detailed:
            marks = context.get('marks')
            sample = marks.get(_lane(proposal['account'], proposal['symbol'])) if isinstance(marks, dict) else None
            if not isinstance(sample, dict) or type(sample.get('at_ms')) is not int:
                return 'HADAR_ENTRY_EVIDENCE_MISSING'
            if not 0 <= now - sample['at_ms'] <= accounts.FRESH_MS:
                return 'HADAR_ACCOUNT_OBSERVATION_STALE'
        try:
            risk = self._scoped_risk(state, source)
            if risk != state['trades'][cid].get('simulation_risk'):
                return 'FINAL_SIMULATION_RISK_CHANGED'
            boundary._source(source, current, now, entry=False)
            prepared, action = boundary._terms(request, source, context['metadata'], formula_risk=risk)
            mark = _number(self._mark(proposal, context, now)['mark_price'])
            if not entry_mark_allowed(source, prepared['execution'], mark):
                return 'TESTNET_MARK_OUTSIDE_ORIGINAL_EXITS'
            order = wire.requested_order(action)
            return accounts.collateral_reason(context, evidence, source['symbol'],
                quantity=_number(order['s']), entry=_number(order['p']), mark=mark)
        except (ValueError, KeyError, TypeError, StateError):
            return 'FINAL_SIMULATION_ENTRY_EVIDENCE_INVALID'
