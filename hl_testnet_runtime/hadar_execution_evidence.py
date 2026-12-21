"""Reconcile Hadar's exchange orders and fills with committed client orders."""
from collections import defaultdict
from decimal import Decimal

from . import card_lifecycle as life, card_sync_evidence as evidence
from . import experimental_external_activity as external
from . import filled_quantity_dispatch as wire
from .experimental_execution_evidence import rejected_without_order
from .experimental_execution_runtime import FINAL, TERMINAL, _lane
from .hadar_release_observation import observation_failure_reason


def _filled_rows(reader, account, requests, end):
    if not requests:
        return {}
    start = min(request['attempt_at_ms'] for request in requests)
    raw = evidence.history(reader, account, start, end)
    by_id = {}
    for row in raw:
        fill = evidence.normalize_fill(row, account, row['coin'], start, end)
        fill.update(direction=row.get('dir'), start_position=row.get('startPosition'))
        if by_id.setdefault(fill['fill_id'], fill) != fill:
            raise evidence.SyncError('FILL_FACT_CHANGED')
    grouped = defaultdict(list)
    for fill in by_id.values():
        grouped[fill['symbol'], fill['oid']].append(fill)
    return grouped


def _open_terms(row, original, order, filled):
    if (row.get('cloid', order['c']) != order['c']
            or row.get('coin') != original['coin']
            or any(row.get(k) != original[k] for k in ('side', 'reduceOnly', 'orderType', 'isTrigger'))
            or row.get('isPositionTpsl', False) is not False
            or any(life.number(row[k]) != life.number(original[k]) for k in ('limitPx', 'triggerPx'))
            or life.number(row['sz'], positive=True) + filled != life.number(order['s'])):
        raise evidence.SyncError('HADAR_OPEN_ORDER_TERMS_OR_FILLS_CHANGED')


def _order_view(request, raw, inventory, fills, trade, now):
    oid = wire.identity(raw, request, now)
    if request.get('observed_oid') not in (None, oid):
        raise evidence.SyncError('HADAR_OBSERVED_ORDER_CHANGED')
    proposal = request['proposal']
    order = wire.requested_order(proposal['action'])
    envelope = raw['order']
    original, stamp = envelope['order'], envelope['statusTimestamp']
    status = envelope['status']
    rows = fills.get((proposal['symbol'], oid), ())
    filled = sum((life.number(row['quantity'], positive=True) for row in rows), Decimal(0))
    quantity = life.number(order['s'], positive=True)
    if (filled > quantity or any(row['side'] != ('B' if order['b'] else 'A') for row in rows)
            or any(row['at_ms'] < request['attempt_at_ms'] for row in rows)):
        raise evidence.SyncError('HADAR_ORDER_FILL_OWNERSHIP_CHANGED')
    opened = inventory.get(oid)
    if status == 'open' and opened is not None:
        _open_terms(opened, original, order, filled)
        status = 'OPEN'
    elif status == 'triggered':
        result = evidence.triggered_take_profit(trade, proposal['leg'], oid, original,
            inventory, rows, quantity, filled, stamp, now)
        status = 'OPEN' if result['state'] == 'ACTIVE' else 'FILLED'
        stamp = result.get('at_ms', stamp)
    elif opened is not None:
        raise evidence.SyncError('HADAR_ORDER_INVENTORY_CHANGED')
    elif status == 'filled' and filled == quantity:
        status = 'FILLED'
    elif status in evidence.CANCELED:
        status = 'CANCELED'
    elif status in evidence.REJECTED and filled == 0:
        status = 'REJECTED'
    else:
        raise evidence.SyncError('HADAR_ORDER_STATUS_OR_FILLS_UNVERIFIED')
    if status in TERMINAL and any(row['at_ms'] > stamp for row in rows):
        raise evidence.SyncError('HADAR_FILL_AFTER_TERMINAL_ORDER')
    return dict(oid=oid, cloid=order['c'], status=status, wire_order=order, at_ms=stamp,
        fills=[{key: row[key] for key in ('fill_id', 'quantity', 'price', 'at_ms')} for row in rows])


def _rejection(request, now, *, old=None):
    proposal = request['proposal']
    fact = dict(request_id=request['request_id'], account=proposal['account'],
        symbol=proposal['symbol'], at_ms=now, reply_digest=life.digest(request['reply']),
        lookup_status='orderStillOpen' if proposal['action']['type'] == 'cancel' else 'unknownOid')
    if old is not None:
        fact['old_order_id'] = old
    return fact


def _reconcile_lane(state, reader, snapshot, requests, inventory, fills, now, *, status_seen=None):
    observed, rejected, cancels = {}, [], []
    coin, account = snapshot['symbol'], snapshot['account']
    for request in requests:
        proposal = request['proposal']
        trade = state['trades'][proposal['card_id']]
        action = proposal['action']
        if action['type'] == 'cancel':
            if request['phase'] != 'OBSERVED' and (request.get('reply') or {}).get('state') == 'REJECTED':
                cancels.append(request)
            continue
        if rejected_without_order(state, request, now_ms=now):
            continue
        oid = request.get('observed_oid')
        old = trade['orders'].get(oid)
        if old and old['status'] in TERMINAL and not fills.get((coin, oid)) and oid not in inventory:
            view = old  # Immutable earlier observation outside the recent fill range.
        else:
            lookup = oid or (request.get('reply') or {}).get('oid') or wire.requested_order(action)['c']
            raw = reader.read('orderStatus', account, oid=str(lookup))
            if raw == {'status': 'unknownOid'} and not oid:
                if (request.get('reply') or {}).get('state') == 'REJECTED':
                    old_id = str(action['modifies'][0]['oid']) if action['type'] == 'batchModify' else None
                    rejected.append(_rejection(request, now, old=old_id))
                continue
            # Keep a positive or non-unknown lookup for an exact committed
            # request even if subsequent order parsing/reconciliation fails.
            # It must never be treated as proof of an unsent entry.
            if status_seen is not None and raw != {'status': 'unknownOid'}:
                status_seen.add(request['request_id'])
            view = _order_view(request, raw, inventory, fills, trade, now)
        if view['oid'] in observed:
            raise evidence.SyncError('HADAR_ORDER_HAS_MULTIPLE_OWNERS')
        observed[view['oid']] = view
    for request in cancels:
        oid = str(request['proposal']['action']['cancels'][0]['o'])
        if observed.get(oid, {}).get('status') == 'OPEN':
            rejected.append(_rejection(request, now, old=oid))
    external = {row['oid']: row for row in snapshot['orders'] if row['oid'] not in observed}
    for (symbol, oid), rows in fills.items():
        if symbol == coin and oid not in observed:
            external.setdefault(oid, dict(oid=oid, cloid=None, status='FILLED', fills=[]))
            external[oid]['fills'] = rows
    return {**snapshot, 'orders': [*observed.values(), *external.values()]}, rejected


def _manual_close(state, snapshot, requests, sample):
    """Identify a complete, external close of the one active bot position."""
    symbol, account = snapshot['symbol'], snapshot['account']
    trades = [t for t in state['trades'].values() if t['account'] == account
              and t['symbol'] == symbol and t['phase'] not in FINAL]
    if not trades:
        return (), None
    rows = snapshot['orders']
    if len(trades) != 1:
        return (), 'HADAR_MANUAL_CLOSE_MULTIPLE_ACTIVE_TRADES'
    trade = trades[0]
    entries = trade['entry_fills']
    if not entries:
        return (), None
    start = min(f['at_ms'] for f in entries.values())
    unowned = [f for row in rows if row['cloid'] is None for f in row['fills'] if f['at_ms'] >= start]
    side, direction = ('B', 'Close Short') if trade['side'] == 'SHORT' else ('A', 'Close Long')
    if life.number(snapshot['position_quantity'], signed=True):
        if any(f['direction'] == direction and f['side'] == side for f in unowned):
            return (), 'HADAR_MANUAL_CLOSE_POSITION_NOT_FLAT'
        return (), None
    if any(row['status'] not in TERMINAL for row in rows):
        return (), 'HADAR_MANUAL_CLOSE_INVENTORY_UNRESOLVED'
    if any(external.request_pending(state, request) for request in requests):
        return (), 'HADAR_MANUAL_CLOSE_REQUEST_UNRESOLVED'
    client_ids = {wire.requested_order(r['proposal']['action'])['c'] for r in requests
                  if r['proposal']['card_id'] == trade['cid']
                  and r['proposal']['action']['type'] in ('order', 'batchModify')}
    owned = [row for row in rows if row['cloid'] in client_ids]
    owned_fills = [f for row in owned for f in row['fills']]
    position = sum((life.number(f['quantity'], positive=True) * (1 if row['wire_order']['b'] else -1)
                    for row in owned for f in row['fills']), Decimal(0))
    if not position:
        return (), None  # The usual bot-owned lifecycle accounts for this close.
    if not unowned:
        return (), 'HADAR_MANUAL_CLOSE_FILLS_MISSING'
    latest_owned = max(f['at_ms'] for f in owned_fills)
    venue_at = sample['venue_at']
    try:
        if type(venue_at) is not int or any(not latest_owned < f['at_ms'] < min(sample['at'], venue_at)
                                            or f['direction'] != direction or f['side'] != side
                                            for f in unowned):
            raise ValueError()
        # Fills from one venue match may have the same timestamp. Starting
        # position reconstructs their order without relying on fill ID order.
        chain = sorted(unowned, key=lambda f: (f['at_ms'],
            -abs(life.number(f['start_position'], signed=True))))
        for fill in chain:
            if life.number(fill['start_position'], signed=True) != position:
                raise ValueError()
            qty = life.number(fill['quantity'], positive=True)
            if qty > abs(position) or (position < 0) != (side == 'B'):
                raise ValueError()
            position += qty if side == 'B' else -qty
        if position != 0:
            raise ValueError()
    except (TypeError, ValueError):
        return (), 'HADAR_MANUAL_CLOSE_FILL_CHAIN_UNVERIFIED'
    return chain, None


def _manual_observation(state, sample, account, closures):
    managed = state.get('external_activity', {}).get('human_managed', {})
    if not (closures or managed):
        return None
    at = sample['at']
    orders = [dict(account=account, symbol=row['coin'], order_id=str(row['oid']),
                   observed_at_ms=at, status='OPEN', origin='UNATTRIBUTED')
              for row in sample['raw_open_orders']]
    fills = [dict({k: v for k, v in fill.items() if k not in ('direction', 'start_position')},
                  origin='EXTERNAL') for rows in closures.values() for fill in rows]
    handoffs = {key: dict(account=account, symbol=rows[0]['symbol'], at_ms=rows[0]['at_ms'],
        reason='EXTERNAL_CLOSE_FILLS', fill_ids=[row['fill_id'] for row in rows])
        for key, rows in closures.items()}
    current = dict(account=account, observed_at_ms=at, inventory_at_ms=at, venue_at_ms=sample['venue_at'],
        positions=sample['positions'], orders=orders, fills=fills, orders_complete=True,
        positions_complete=True, history_complete=True, history_cursor_ms=at,
        current_action_symbols=[fact['symbol'] for key, fact in managed.items() if key not in closures])
    return dict(version=external.VERSION, accounts={account: current}, human_managed=handoffs)


def execution_context(store, observer, state, sample, context):
    account, reader = observer.account, observer.public
    requests = defaultdict(list)
    for request in state['requests'].values():
        if request['phase'] == 'ABORTED_UNSENT':
            continue
        proposal = request['proposal']
        if proposal['account'] != account or request['domain'] != state['domain']:
            raise evidence.SyncError('HADAR_EXECUTION_ACCOUNT_MISMATCH')
        requests[proposal['symbol']].append(request)
    # Only the active or unresolved orders require a current historical window.
    active = [r for entries in requests.values() for r in entries
              if state['trades'][r['proposal']['card_id']]['phase'] not in FINAL]
    end = observer.now()
    fills = _filled_rows(reader, account, active, end)
    inventory = {str(row['oid']): row for row in sample['raw_open_orders']}
    snapshots, rejected, blocked, closures, close_reasons = [], [], {}, {}, {}
    lane_errors = {}
    status_seen = set()
    for snapshot in context['snapshots']:
        symbol = snapshot['symbol']
        try:
            lane, facts = _reconcile_lane(state, reader, snapshot, requests[symbol],
                                          inventory, fills, observer.now(), status_seen=status_seen)
            archived = store.archived_orders(account, symbol, (
                row['oid'] for row in lane['orders'] if row['cloid'] is None))
            for row in lane['orders']:
                prior = archived.get(row['oid'])
                if prior is None:
                    continue
                known = {f['fill_id']: f for f in prior['fills']}
                side = 'B' if prior['wire_order']['b'] else 'A'
                if row['status'] == 'OPEN' or any(
                        f['side'] != side or known.get(f['fill_id']) != {
                            k: f[k] for k in ('fill_id', 'quantity', 'price', 'at_ms')}
                        for f in row['fills']):
                    raise evidence.SyncError('HADAR_ARCHIVED_ORDER_EVIDENCE_CHANGED')
                row.update(prior)
            key = _lane(account, symbol)
            closed, reason = _manual_close(state, lane, requests[symbol], sample)
            if closed:
                closures[key] = closed
            elif reason:
                close_reasons[key] = reason
        except (ValueError, TypeError, KeyError) as exc:
            if getattr(exc, 'http_status', None) == 429:
                raise
            lane, facts = snapshot, []
            key = _lane(account, symbol)
            blocked[key] = 'HADAR_ORDER_OR_FILL_RECONCILIATION_REQUIRED'
            lane_errors[key] = observation_failure_reason(exc)
        snapshots.append({**lane, 'at_ms': observer.now()})
        rejected.extend(facts)
    context.update(snapshots=snapshots, unverified_lanes=blocked, lane_observation_errors=lane_errors,
        order_status_seen_requests=sorted(status_seen),
        rejected_requests=rejected,
        manual_closure_observation=_manual_observation(state, sample, account, closures),
        manual_closure_wait_reasons=close_reasons)
    return context
