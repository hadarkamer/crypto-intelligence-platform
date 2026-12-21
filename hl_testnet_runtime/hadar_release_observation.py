"""Read-only Hyperliquid checks for Hadar's separate account."""
from collections import defaultdict
from threading import Lock

from . import card_lifecycle as life, checks
from .account_balance_review import _perp
from .experimental_execution_runtime import _lane
from .experimental_market_context import MarketSnapshot, MarketContextError
from .card_sync_evidence import SyncError
from .request_budget import BudgetError
from .hadar_account_read import _retry_delay
from .two_account_execution import entry_action_headroom

KEY_ENV = 'HADAR_HYPERLIQUID_API_PRIVATE_KEY'
SYMBOLS = ('HYPE', 'SOL', 'XRP', 'ETH')


class ReadWait(ValueError):
    """Fixed code. No address, credential, network body or equity in logs."""
    def __init__(self, code, *, reason=None):
        super().__init__(code)
        self.reason = reason or code


def observation_failure_reason(exc):
    """Redacted causes from the existing readers, never remote response text."""
    if isinstance(exc, ReadWait):
        return exc.reason
    if isinstance(exc, BudgetError):
        return str(exc)  # BudgetError is a fixed local code.
    status = getattr(exc, 'http_status', None)
    if status == 429:
        return 'WAITING_FOR_HYPERLIQUID_RATE_LIMIT'
    if type(status) is int and 400 <= status <= 599:
        return f'HADAR_HYPERLIQUID_HTTP_{status}'
    if isinstance(exc, (checks.Blocked, SyncError)):
        if str(exc) in ('READ_UNAVAILABLE', 'PUBLIC_READ_UNAVAILABLE'):
            return 'HADAR_HYPERLIQUID_READ_FAILED'
        return str(exc)  # Fixed local validation/reader refusal codes.
    if isinstance(exc, MarketContextError):
        if str(exc) == 'FRESH_TESTNET_MARK_CONTEXT_REQUIRED':
            return 'HADAR_ACCOUNT_OBSERVATION_STALE'
        return str(exc)
    if isinstance(exc, (KeyError, TypeError, ValueError)):
        return 'HADAR_ACCOUNT_OBSERVATION_DATA_INVALID'
    return 'HADAR_ACCOUNT_OBSERVATION_UNAVAILABLE'



def verify_signer(env, account, info, *, wallet_from_key=None):
    return linked_wallet(env, account, info, wallet_from_key=wallet_from_key)[0]


def linked_wallet(env, account, info, *, wallet_from_key=None):
    """Derive and prove the exact agent without returning key material to logs."""
    key = env.get(KEY_ENV)
    if not key:
        return 'API_WALLET_NOT_CONFIGURED', None
    try:
        if wallet_from_key is None:
            from eth_account import Account
            wallet_from_key = Account.from_key
        wallet = wallet_from_key(key)
        agent = life.address(wallet.address)
    except Exception:
        return 'API_WALLET_KEY_INVALID', None
    if agent == account:
        return 'ACCOUNT_KEY_IS_NOT_API_WALLET', None
    link = info.read('userRole', user=agent)
    try:
        if link['role'] == 'agent' and life.address(link['data']['user']) == account:
            return 'API_WALLET_LINK_VERIFIED', wallet
    except (TypeError, KeyError, ValueError):
        pass
    return 'API_WALLET_ACCOUNT_MISMATCH', None


class AccountObserver:
    def __init__(self, account, env, info, public, clock, *, wallet_from_key=None):
        self.account, self.env, self.info, self.public = life.address(account), env, info, public
        self.now = clock
        self.wallet_from_key = wallet_from_key
        self.protection_info = info
        self.retry_at = 0
        self.signer = ('API_WALLET_UNCHECKED', 0)
        self.lock = Lock()

    def observe(self, symbols, *, for_entry=True, entry_symbols=None):
        with self.lock:
            if self.now() < self.retry_at:
                raise ReadWait('WAITING_FOR_HYPERLIQUID_RATE_LIMIT')
            try:
                return self._observe(symbols, for_entry=for_entry, entry_symbols=entry_symbols)
            except Exception as exc:
                if getattr(exc, 'http_status', None) == 429:
                    self.retry_at = self.now() + 1000 * _retry_delay(getattr(exc, 'retry_after', None))
                    raise ReadWait('WAITING_FOR_HYPERLIQUID_RATE_LIMIT') from None
                if isinstance(exc, ReadWait):
                    raise
                raise ReadWait('HADAR_ACCOUNT_OBSERVATION_UNAVAILABLE',
                               reason=observation_failure_reason(exc)) from None

    @staticmethod
    def asset_observation(market, raw, account, symbol, now):
        # Current venue responses can include a mark on activeAssetData.
        # Price admission still uses the independently clocked market context.
        if 'markPx' in raw:
            life.number(raw['markPx'], positive=True)
            raw = {key: value for key, value in raw.items() if key != 'markPx'}
        return market.active_asset_data(raw, account=account, symbol=symbol, now_ms=now)

    def _observe(self, symbols, *, for_entry, entry_symbols):
        account, at = self.account, self.now()
        if not set(symbols) <= set(SYMBOLS):
            raise ReadWait('HADAR_UNAPPROVED_ASSET')
        info = self.info if for_entry else self.protection_info
        mode = info.read('userAbstraction', user=account) if for_entry else None
        if for_entry and mode not in ('disabled', 'unifiedAccount'):
            raise ReadWait('HADAR_COLLATERAL_MODE_UNVERIFIED')
        perp = info.read('clearinghouseState', user=account)
        if for_entry:
            totals = _perp(perp)
            if mode == 'unifiedAccount':
                _, unheld = checks.unified_usdc(info.read('spotClearinghouseState', user=account))
            else:
                unheld = checks.number(totals['withdrawable_usd'])
        positions = {}
        for row in perp['assetPositions']:
            position = row['position']
            coin = life.ident(position['coin'], r'[A-Za-z0-9:@._-]{1,64}')
            if coin in positions:
                raise ReadWait('HADAR_INCOMPLETE_POSITION_LIST')
            life.number(position['szi'], signed=True)
            positions[coin] = position['szi']
        orders = self.public.read('frontendOpenOrders', account)
        if not isinstance(orders, list) or len(orders) > 10000:
            raise ReadWait('HADAR_INCOMPLETE_OPEN_ORDER_LIST')
        grouped, order_ids = defaultdict(list), set()
        for row in orders:
            oid, symbol = row['oid'], row['coin']
            if type(oid) is not int or not 0 < oid < 2**64 or oid in order_ids or not isinstance(symbol, str) or not symbol:
                raise ReadWait('HADAR_INCOMPLETE_OPEN_ORDER_LIST')
            order_ids.add(oid)
            grouped[symbol].append(dict(oid=str(oid), cloid=None, status='OPEN', fills=[]))

        market = MarketSnapshot(info.read('metaAndAssetCtxs'), observed_at_ms=at)
        headroom = entry_action_headroom(account, info) if for_entry else None
        result = dict(at=at, venue_at=perp.get('time'), mode=mode, signer=self.signer[0], action_headroom=headroom,
            positions=positions, open_orders=dict(grouped), raw_open_orders=orders,
            meta=market.metadata, assets={})
        for symbol in sorted(set(symbols)):
            if not for_entry or entry_symbols is not None and symbol not in entry_symbols:
                result['assets'][symbol] = dict(mark=market.mark(account=account, symbol=symbol, now_ms=self.now()))
                continue
            active = info.read('activeAssetData', user=account, coin=symbol)
            now = self.now()
            active = self.asset_observation(market, active, account, symbol, now)
            free, max_size = checks.capacity(active, account, symbol)
            leverage = active.get('leverage')
            if not isinstance(leverage, dict) or leverage.get('type') not in ('cross', 'isolated'):
                raise ReadWait('HADAR_LEVERAGE_UNVERIFIED')
            mark = market.mark(account=account, symbol=symbol, now_ms=now)
            result['assets'][symbol] = dict(available_usd=life.text(min(unheld, free)),
                max_trade_size=life.text(max_size), leverage=leverage.get('value'), mark=mark)
        if for_entry and info.read('userAbstraction', user=account) != mode:
            raise ReadWait('WAITING_FOR_FRESH_ACCOUNT_OBSERVATION',
                           reason='HADAR_COLLATERAL_MODE_CHANGED')
        if not 0 <= self.now() - at <= 15_000:
            raise ReadWait('WAITING_FOR_FRESH_ACCOUNT_OBSERVATION',
                           reason='HADAR_ACCOUNT_OBSERVATION_STALE')
        return result

    def check_signer(self, *, refresh=False):
        with self.lock:
            status, checked_at = self.signer
            if not refresh and checked_at and self.now() - checked_at < 300_000:
                return status
            if self.now() < self.retry_at:
                raise ReadWait('WAITING_FOR_HYPERLIQUID_RATE_LIMIT')
            try:
                status = verify_signer(self.env, self.account, self.info,
                                       wallet_from_key=self.wallet_from_key)
            except Exception as exc:
                if getattr(exc, 'http_status', None) == 429:
                    self.retry_at = self.now() + 1000 * _retry_delay(getattr(exc, 'retry_after', None))
                status = 'API_WALLET_LINK_UNAVAILABLE'
            self.signer = (status, self.now())
            return status

    def context(self, state, sample):
        account, at = self.account, sample['at']
        sources = {cid: entry['source']['symbol'] for cid, entry in state['sources'].items()}
        symbols = set(sources.values()) | {t['symbol'] for t in state['trades'].values()}
        snapshots = [dict(environment='mainnet', account=account, symbol=symbol, at_ms=at,
            history_complete=True, orders_complete=True, position_complete=True,
            position_quantity=sample['positions'].get(symbol, '0'),
            orders=sample['open_orders'].get(symbol, [])) for symbol in sorted(symbols)]
        assets = sample['assets']
        return dict(basis_revision=state['revision'], inventory_accounts=[account],
            inventory_complete=True, inventory_at_ms=at, snapshots=snapshots, metadata=sample['meta'],
            marks={_lane(account, symbol): asset['mark'] for symbol, asset in assets.items()},
            entry_accounts={cid: dict(account=account, agent=account, at_ms=at,
                action_headroom=sample['action_headroom'],
                available_collateral_usd=assets[symbol]['available_usd'],
                max_trade_size=assets[symbol]['max_trade_size'],
                leverage=assets[symbol]['leverage']) for cid, symbol in sources.items()
                if symbol in assets and 'available_usd' in assets[symbol]})
