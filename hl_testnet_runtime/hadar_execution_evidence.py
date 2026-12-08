"""Reconcile Hadar's exchange orders and fills with committed client orders."""
from collections import defaultdict
from decimal import Decimal

from . import card_lifecycle as life, card_sync_evidence as evidence
from . import filled_quantity_dispatch as wire
from .experimental_execution_evidence import rejected_without_order
from .experimental_execution_runtime import FINAL, TERMINAL, _lane


def _filled_rows(reader, account, requests, end):
    if not requests:
        return {}
    start = min(request['attempt_at_ms'] for request in requests)
    raw = evidence.history(reader, account, start, end)
    by_id = {}
    for row in raw:
        fill = evidence.normalize_fill(row, account, row['coin'], start, end)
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


def _reconcile_lane(state, reader, snapshot, requests, inventory, fills, now):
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
    snapshots, rejected, blocked = [], [], {}
    for snapshot in context['snapshots']:
        symbol = snapshot['symbol']
        try:
            lane, facts = _reconcile_lane(state, reader, snapshot, requests[symbol],
                                          inventory, fills, observer.now())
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
        except (ValueError, TypeError, KeyError) as exc:
            if getattr(exc, 'http_status', None) == 429:
                raise
            lane, facts = snapshot, []
            blocked[_lane(account, symbol)] = 'HADAR_ORDER_OR_FILL_RECONCILIATION_REQUIRED'
        snapshots.append({**lane, 'at_ms': observer.now()})
        rejected.extend(facts)
    context.update(snapshots=snapshots, unverified_lanes=blocked, rejected_requests=rejected)
    return context
