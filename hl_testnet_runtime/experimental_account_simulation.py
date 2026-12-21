"""Account-scoped policy and venue evidence for the isolated manager."""
from decimal import Decimal, localcontext

import approved_alert_contract as contract
from . import card_lifecycle as life, experimental_external_activity as external
from .experimental_execution_state import StateError
from .filled_quantity_dispatch import requested_order

HADAR = 'hadar'
YOAV_ROLES = ('long_account', 'short_account')
ACTIVE_SHORTS = frozenset((*identity, 'SHORT') for identity in contract.NEW_ENTRY_IDENTITIES)
HADAR_SUPPORTED_LONGS = frozenset((
    ('maxpain', 'ETH_MAXPAIN_LONG_DIST1_3', 'ETH', 'LONG'),
    ('maxpain', 'XRP_MAXPAIN_LONG_DIST2_4_SHORT_TF', 'XRP', 'LONG'),
))
HADAR_MAINNET_IDENTITIES = ACTIVE_SHORTS | HADAR_SUPPORTED_LONGS
# A historical approved-alert fixture exercises a long and the private route.
REHEARSAL_LONG = ('maxpain', 'HYPE_MAXPAIN_DIST05_15_LONG_TF', 'HYPE', 'LONG')
HADAR_ALLOCATION = '100'
YOAV_ALLOCATION = '40'
FRESH_MS = 15_000
MIN_NOTIONAL_USD = Decimal(10)


class ObservationUnavailable(StateError):
    """The current observation cannot grant entry or protection authority."""
    def __init__(self, code, *, reason=None):
        super().__init__(code)
        self.reason = reason or code


def account_policy(recipient, roster):
    allowed = {HADAR: HADAR_MAINNET_IDENTITIES | {REHEARSAL_LONG},
               'short_account': ACTIVE_SHORTS, 'long_account': frozenset()}
    identities = {tuple(row) for row in roster}
    if recipient not in allowed or not identities <= allowed[recipient]:
        raise StateError('INVALID_SIMULATION_RECIPIENT_ROSTER')
    return dict(recipient=recipient, roster=[list(row) for row in sorted(identities)],
        allocation_usd=HADAR_ALLOCATION if recipient == HADAR else YOAV_ALLOCATION)


def scoped(state):
    policy = state.get('account_policy')
    if policy is None or state.get('domain') == 'software':
        return policy is not None
    if state.get('domain') != 'mainnet' or policy.get('recipient') != HADAR:
        return False
    roster = {tuple(identity) for identity in policy['roster']}
    return roster <= HADAR_MAINNET_IDENTITIES and policy == account_policy(HADAR, roster)


def allows(state, message):
    policy = state['account_policy']
    recipient = policy['recipient']
    identity = [message[field] for field in ('family', 'rule_id', 'symbol', 'side')]
    return (contract.is_approved(message) and
            (recipient == HADAR or contract.new_entry_allowed(message)) and
            identity in policy['roster'])


def risk_snapshot(state, source):
    # The same bracket risk verifier used by the existing manager checks
    # this fixed simulation allocation, independently of quantity rounding.
    from . import formula_accounting as accounting
    allocation = state['account_policy']['allocation_usd']
    planned = life.text(Decimal(allocation) * Decimal(accounting.FRACTION))
    return dict(policy=accounting.VERSION, formula=source['rule_id'],
        balance_usd=allocation, revision=0, fraction=accounting.FRACTION,
        planned_usd=planned)


def _fresh(value, now):
    return type(value) is int and 0 <= now - value <= FRESH_MS


def inventory(state, context, now):
    accounts = sorted(set(state['routes'].values()))
    snapshots = context.get('snapshots')
    def unavailable(reason):
        return ObservationUnavailable('WAITING_FOR_FRESH_ACCOUNT_OBSERVATION', reason=reason)
    if (context.get('inventory_complete') is not True
            or context.get('inventory_accounts') != accounts
            or not isinstance(snapshots, list)):
        raise unavailable('HADAR_ACCOUNT_INVENTORY_INCOMPLETE')
    if not _fresh(context.get('inventory_at_ms'), now):
        raise unavailable('HADAR_ACCOUNT_OBSERVATION_STALE' if type(context.get('inventory_at_ms')) is int
                          else 'HADAR_ACCOUNT_INVENTORY_INCOMPLETE')
    symbols = set()
    for snapshot in snapshots:
        if (not isinstance(snapshot, dict) or snapshot.get('account') != accounts[0]
                or snapshot.get('environment') != 'mainnet'
                or not isinstance(snapshot.get('symbol'), str) or snapshot['symbol'] in symbols
                or any(snapshot.get(key) is not True for key in
                       ('history_complete', 'orders_complete', 'position_complete'))
                or not isinstance(snapshot.get('orders'), list)):
            raise unavailable('HADAR_ACCOUNT_INVENTORY_INCOMPLETE')
        if not _fresh(snapshot.get('at_ms'), now):
            raise unavailable('HADAR_ACCOUNT_OBSERVATION_STALE' if type(snapshot.get('at_ms')) is int
                              else 'HADAR_ACCOUNT_INVENTORY_INCOMPLETE')
        symbols.add(snapshot['symbol'])
    required = {item['source']['symbol'] for item in state['sources'].values()}
    required.update(trade['symbol'] for trade in state['trades'].values()
                    if trade['phase'] not in ('CLOSED', 'CANCELED_WITHOUT_FILL', 'MANUALLY_CLOSED'))
    if not required <= symbols:
        raise unavailable('HADAR_ACCOUNT_INVENTORY_INCOMPLETE')
    return snapshots


def market_view(state, snapshot):
    """Isolate unowned venue activity; an order or fill never becomes bot-owned."""
    account, symbol = snapshot['account'], snapshot['symbol']
    _, cloids = external.ownership(state, {}, account)
    position = life.number(snapshot['position_quantity'], signed=True)
    owned, external_orders = [], []
    for order in snapshot['orders']:
        request = cloids.get(order['cloid'])
        if request is not None and request['proposal']['symbol'] == symbol:
            if (order['wire_order'] != requested_order(request['proposal']['action'])
                    or request['observed_oid'] not in (None, order['oid'])):
                return None, 'BOT_ORDER_TERMS_OR_ID_CHANGED'
            owned.append(order)
        else:
            external_orders.append(order)
    bot_position = sum((life.number(fill['quantity'], positive=True)
                        * (1 if order['wire_order']['b'] else -1)
                        for order in owned
                        if state['trades'][cloids[order['cloid']]['proposal']['card_id']]['phase']
                        != external.MANUAL_CLOSED
                        for fill in order['fills']), Decimal(0))
    since = [request['attempt_at_ms'] for request in cloids.values()
             if request['proposal']['symbol'] == symbol and
             state['trades'][request['proposal']['card_id']]['phase']
             not in ('CLOSED', 'CANCELED_WITHOUT_FILL', 'MANUALLY_CLOSED')]
    changed_manually = since and any(fill['at_ms'] >= min(since)
        for order in external_orders for fill in order['fills'])
    view = {**snapshot, 'orders': owned}
    if (position != bot_position or changed_manually
            or any(order['status'] == 'OPEN' for order in external_orders)):
        return view, 'MANUAL_OR_UNATTRIBUTED_MARKET_ACTIVITY'
    return view, None


def collateral_reason(context, account_evidence, symbol, *, quantity, entry, mark):
    """Use current free collateral net of existing positions and venue orders."""
    if quantity * entry < MIN_NOTIONAL_USD:
        return 'BELOW_VENUE_MINIMUM_NOTIONAL'
    try:
        free = life.number(account_evidence['available_collateral_usd'])
        leverage = account_evidence['leverage']
        limit = life.number(account_evidence['max_trade_size']) if 'max_trade_size' in account_evidence else None
        asset = next(item for item in context['metadata']['universe'] if item['name'] == symbol)
        if type(leverage) is not int or not 1 <= leverage <= asset['maxLeverage']:
            raise ValueError()
    except (ValueError, KeyError, TypeError, StopIteration):
        return 'ACCOUNT_COLLATERAL_UNVERIFIED'
    if limit is not None and quantity > limit:
        return 'ABOVE_VENUE_MAXIMUM_SIZE'
    with localcontext() as ctx:
        ctx.prec = 60
        if quantity * max(entry, mark) > free * leverage:
            return 'INSUFFICIENT_AVAILABLE_COLLATERAL'
    return None
