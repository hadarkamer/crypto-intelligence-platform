"""Settlement of closed Hadar trades using their exact Hyperliquid fills."""
from decimal import Decimal, localcontext

from . import card_lifecycle as life, formula_accounting as accounting
from . import experimental_external_activity as external
from .card_sync_evidence import history, normalize_fill

LEDGER = 'hadar_compounding'
CLOSED = ('CLOSED', external.MANUAL_CLOSED)


def tracked(state, trade):
    source = trade['source']
    rule = source['rule_id']
    return (trade['account'] == state['routes']['short_account']
            and any(rule == row[1] for row in state['account_policy']['roster'])
            and trade['phase'] in CLOSED and bool(trade['entry_fills']))


def risk_for(state, formula):
    ledger = state.get(LEDGER, {})
    if not ledger.get('ready'):
        raise accounting.AccountingError('HADAR_HISTORY_RECONCILIATION_PENDING')
    if (any(t['source']['rule_id'] == formula for t in ledger['backfill_pending'].values())
            or any(t['source']['rule_id'] == formula and tracked(state, t) and not t.get('settlement')
                   for t in state['trades'].values())):
        raise accounting.AccountingError('FORMULA_NET_SETTLEMENT_PENDING')
    portfolio = ledger['portfolios'][formula]
    balance = life.number(portfolio['balance_usd'], signed=True)
    if balance <= 0:
        raise accounting.AccountingError('FORMULA_CAPITAL_EXHAUSTED')
    with localcontext() as context:
        context.prec = 60
        risk = dict(policy=accounting.VERSION, formula=formula, balance_usd=portfolio['balance_usd'],
                    revision=portfolio['revision'], fraction=accounting.FRACTION,
                    planned_usd=life.text(balance * Decimal(accounting.FRACTION)))
    accounting.validate_risk(risk, formula)
    return risk


def next_trade(state, now):
    ledger = state[LEDGER]
    candidates = dict(ledger['backfill_pending'])
    candidates.update({cid: t for cid, t in state['trades'].items()
                       if tracked(state, t) and not t.get('settlement')})
    # Work on the earliest unsettled close of each formula. A delayed
    # settlement leaves the other formulas available for their own work.
    first = {}
    for trade in sorted(candidates.values(), key=lambda t: (
            max([f['at_ms'] for f in t['exit_fills'].values()] or
                [t.get('manual_closure', {}).get('confirmed_at_ms', 0)]), t['cid'])):
        first.setdefault(trade['source']['rule_id'], trade)
    return min((t for t in first.values() if t.get('hadar_settlement_retry_ms', 0) <= now),
               key=lambda t: t.get('hadar_settlement_retry_ms', 0), default=None)


def _fills(trade):
    entries = trade['entry_fills']
    exits = dict(trade['exit_fills'])
    start = min(f['at_ms'] for f in entries.values())
    if trade['phase'] == external.MANUAL_CLOSED:
        if not external.closure_verified(trade):
            raise accounting.AccountingError('HADAR_MANUAL_CLOSE_UNVERIFIED')
        for fill in trade['manual_closure_snapshot']['fills']:
            if fill['at_ms'] >= start and fill['fill_id'] not in entries and fill['fill_id'] not in exits:
                exits[fill['fill_id']] = dict(fill, order_id=fill['oid'])
    if (set(entries) & set(exits) or not exits or
            sum(Decimal(f['quantity']) for f in entries.values()) !=
            sum(Decimal(f['quantity']) for f in exits.values())):
        raise accounting.AccountingError('FORMULA_CLOSE_FILLS_PENDING')
    return entries, exits, start, max(f['at_ms'] for f in exits.values())


def collect(trade, reader):
    """Collect immutable costs and one funding page outside the locked journal."""
    entries, exits, start, end = _fills(trade)
    account, symbol = trade['account'], trade['symbol']
    expected = {**entries, **exits}
    entry_side = 'B' if trade['side'] == 'LONG' else 'A'
    costs = trade.get('hadar_fill_costs')
    if costs is None:
        observed = {}
        for raw in history(reader, account, start, end):
            row = normalize_fill(raw, account, symbol, start, end)
            if row is None:
                continue
            fid = row['fill_id']
            fill = expected.get(fid)
            if fill is None:
                raise accounting.AccountingError('FORMULA_FILL_OWNERSHIP_AMBIGUOUS')
            if (row['oid'] != fill['order_id'] or row['at_ms'] != fill['at_ms']
                    or row['side'] != (entry_side if fid in entries else ('A' if entry_side == 'B' else 'B'))
                    or any(Decimal(row[k]) != Decimal(fill[k]) for k in ('quantity', 'price'))):
                raise accounting.AccountingError('FORMULA_FILL_COST_CONFLICT')
            if row['fee_token'] != 'USDC':
                raise accounting.AccountingError('FORMULA_FEE_CURRENCY_REQUIRES_REVIEW')
            fact = (life.number(row['fee'], signed=True), life.number(raw.get('closedPnl'), signed=True))
            if (fid in entries and fact[1]) or observed.setdefault(fid, fact) != fact:
                raise accounting.AccountingError('FORMULA_FILL_COST_CONFLICT')
        if set(observed) != set(expected):
            raise accounting.AccountingError('FORMULA_ACTUAL_FEES_PENDING')
        with localcontext() as context:
            context.prec = 60
            costs = dict(fees=life.text(sum(f[0] for f in observed.values())),
                         gross=life.text(sum(f[1] for f in observed.values())))
    scan = trade.get('funding_scan', {'rows': {}, 'next_ms': start})
    page_start = scan['next_ms']
    page_end = min(end, page_start + accounting.DAY_MS)
    spec = dict(account=account, symbol=symbol, start=page_start, end=page_end, final_ms=end)
    try:
        page = accounting.funding_page(spec, reader.read('userFunding', account, start=page_start, end=page_end))
    except (ValueError, OSError) as exc:
        # Preserve already verified fees while the venue's funding data is unavailable.
        return costs, None, None, (str(exc) if isinstance(exc, accounting.AccountingError)
                                   else 'FORMULA_ACTUAL_FUNDING_PENDING')
    facts = dict(scan['rows'])
    for key, value in page['rows'].items():
        if facts.setdefault(key, value) != value:
            raise accounting.AccountingError('FORMULA_FUNDING_FACT_CHANGED')
    updated = {**page, 'rows': facts}
    funding = None
    if updated['complete']:
        funding = accounting._funding({**trade, 'exit_fills': exits, 'funding_scan': updated})
    return costs, updated, funding, None


def record(state, observed, result, now):
    ledger = state[LEDGER]
    cid = observed['cid']
    past = cid in ledger['backfill_pending']
    trade = (ledger['backfill_pending'] if past else state['trades']).get(cid)
    if trade is None or trade.get('settlement') or trade != observed:
        return
    costs, scan, funding, error = result
    if costs is not None:
        trade['hadar_fill_costs'] = costs
    if scan is not None:
        trade['funding_scan'] = scan
    if funding is None:
        trade['accounting_pending'] = error or 'FORMULA_ACTUAL_FUNDING_PENDING'
        if error:
            trade['hadar_settlement_retry_ms'] = now + 60_000
        return
    formula = trade['source']['rule_id']
    portfolio = ledger['portfolios'][formula]
    with localcontext() as context:
        context.prec = 60
        before = Decimal(portfolio['balance_usd'])
        net = Decimal(costs['gross']) - Decimal(costs['fees']) + funding
        after = life.text(before + net)
        revision = portfolio['revision'] + 1
        receipt = dict(formula=formula, at_ms=now, gross_usd=costs['gross'], fees_usd=costs['fees'],
                       funding_usd=life.text(funding), net_usd=life.text(net),
                       balance_before_usd=life.text(before), balance_after_usd=after, revision=revision)
        life.number(after, signed=True)
    portfolio.update(balance_usd=after, revision=revision)
    if past:
        ledger['backfill_receipts'][cid] = receipt
        del ledger['backfill_pending'][cid]
    else:
        trade['settlement'] = receipt
        for key in ('accounting_pending', 'hadar_settlement_retry_ms', 'funding_scan', 'hadar_fill_costs'):
            trade.pop(key, None)
