"""Read-only startup check for Hadar's separate Render service."""
from contextlib import contextmanager
from email.utils import parsedate_to_datetime
import json
import math
import os
import threading
import time

from . import checks
from .account_balance_review import KNOWN_MODES, _perp
from .card_sync_evidence import PublicReader
from .two_account_execution import SERVICE as YOAV_SERVICE

ADDRESS_ENV = 'HADAR_HYPERLIQUID_ACCOUNT_ADDRESS'
DAY_MS = 86_400_000
FILL_CAP = 2000
VERIFIED_SECTIONS = ('balance_and_margin', 'positions', 'open_orders', 'fills_last_24h')
RATE_LIMIT_COOLDOWN_SECONDS = 65
MAX_RATE_LIMIT_WAIT_SECONDS = 120
MAX_RATE_LIMIT_RETRIES = 2
_status = 'WAITING_FOR_ACCOUNT'


@contextmanager
def _read_stage(name, report_failure):
    try:
        yield
    except (ValueError, OSError, TypeError, KeyError) as exc:
        if report_failure is not None:
            report_failure(name, exc)
        raise


def _log_read_failure(stage, error):
    detail = dict(stage=stage, error_type=type(error).__name__)
    cause = error.__cause__ or error.__context__
    if cause is not None:
        detail['cause_type'] = type(cause).__name__
    status = getattr(error, 'http_status', None)
    if type(status) is int and 100 <= status <= 599:
        detail['http_status'] = status
    print(json.dumps({'hadar_account_read_failure': detail}, sort_keys=True), flush=True)


def _retry_delay(header):
    if not header:
        return RATE_LIMIT_COOLDOWN_SECONDS
    try:
        if header.isascii() and header.isdecimal():
            seconds = int(header)
        else:
            when = parsedate_to_datetime(header)
            seconds = math.ceil(when.timestamp() - time.time())
    except (ValueError, TypeError, OverflowError):
        return RATE_LIMIT_COOLDOWN_SECONDS
    return max(seconds, RATE_LIMIT_COOLDOWN_SECONDS)


def _observe_with_rate_limit_backoff(account, *, info, public):
    for attempt in range(MAX_RATE_LIMIT_RETRIES + 1):
        try:
            return observe(account, info=info, public=public,
                           now_ms=time.time_ns() // 1_000_000,
                           report_failure=_log_read_failure)
        except ValueError as exc:
            if getattr(exc, 'http_status', None) != 429 or attempt >= MAX_RATE_LIMIT_RETRIES:
                raise
            delay = _retry_delay(getattr(exc, 'retry_after', None))
            if delay > MAX_RATE_LIMIT_WAIT_SECONDS:
                raise
            print(json.dumps({'hadar_account_read_retry': dict(
                http_status=429, retry=attempt + 1, delay_seconds=delay)}), flush=True)
            time.sleep(delay)


def observe(account, *, info, public, now_ms, report_failure=None):
    """Read one bounded snapshot. Return only account-mode and inventory facts."""
    account = checks.address(account)
    with _read_stage('userRole', report_failure):
        if info.read('userRole', user=account) != {'role': 'user'}:
            raise checks.Blocked('HYPERLIQUID_USER_ACCOUNT_REQUIRED')
    with _read_stage('userAbstraction', report_failure):
        mode = info.read('userAbstraction', user=account)
        if mode not in KNOWN_MODES:
            raise checks.Blocked('UNRECOGNIZED_ACCOUNT_MODE')
    with _read_stage('clearinghouseState', report_failure):
        perp_state = info.read('clearinghouseState', user=account)
        margin = _perp(perp_state)
    with _read_stage('spotClearinghouseState', report_failure):
        total, unheld = checks.unified_usdc(info.read('spotClearinghouseState', user=account))
    with _read_stage('frontendOpenOrders', report_failure):
        orders = public.read('frontendOpenOrders', account)
        if (not isinstance(orders, list) or len(orders) > 10000
                or any(not isinstance(row, dict) or type(row.get('oid')) is not int
                       or row['oid'] <= 0 or not isinstance(row.get('coin'), str)
                       for row in orders)
                or len({row['oid'] for row in orders}) != len(orders)):
            raise checks.Blocked('INVALID_OPEN_ORDER_RESPONSE')
    with _read_stage('userFillsByTime', report_failure):
        fills = public.read('userFillsByTime', account, start=now_ms - DAY_MS, end=now_ms)
        if (not isinstance(fills, list) or len(fills) > FILL_CAP
                or any(not isinstance(row, dict) or type(row.get('oid')) is not int
                       or row['oid'] <= 0 or type(row.get('time')) is not int
                       or not now_ms - DAY_MS <= row['time'] <= now_ms
                       for row in fills)):
            raise checks.Blocked('INVALID_FILL_RESPONSE')
    with _read_stage('userAbstractionRecheck', report_failure):
        if info.read('userAbstraction', user=account) != mode:
            raise checks.Blocked('ACCOUNT_MODE_CHANGED_DURING_READ')
    positions = [row['position'] for row in perp_state['assetPositions']]
    return dict(account_mode=mode, perp=margin, spot_usdc_total=format(total, 'f'),
                spot_usdc_unheld=format(unheld, 'f'),
                position_symbols=sorted(row['coin'] for row in positions
                                        if checks.number(row['szi'], signed=True)),
                open_orders=len(orders), open_order_symbols=sorted({row['coin'] for row in orders}),
                fills_in_last_24h=len(fills), fill_page_at_limit=len(fills) == FILL_CAP)


def _startup(env):
    global _status
    account = env.get(ADDRESS_ENV, '')
    if not account:
        return
    # No journal or signer may be provisioned on the account-read deployment.
    if (env.get('RENDER_SERVICE_ID') == YOAV_SERVICE
            or any(value for name, value in env.items() if name.startswith('HL_TESTNET_'))):
        _status = 'READ_ONLY_SERVICE_CONFIGURATION_REQUIRED'
        return
    _status = 'READING_ACCOUNT'
    try:
        _observe_with_rate_limit_backoff(account, info=checks.InfoReader(),
                                         public=PublicReader())
        _status = 'ACCOUNT_OBSERVED'
    except checks.Blocked as exc:
        _status = str(exc)
    except (ValueError, OSError, TypeError, KeyError):
        _status = 'ACCOUNT_READ_UNAVAILABLE'
    print(json.dumps({'hadar_account_read_status': _status}), flush=True)


def post_worker_init(_worker):
    # Gunicorn uses a single worker. The HTTP handler never triggers a read.
    if os.environ.get(ADDRESS_ENV):
        threading.Thread(target=_startup, args=(os.environ,), daemon=True,
                         name='hadar-account-read').start()


def application(environ, start_response):
    if (environ.get('REQUEST_METHOD') not in ('GET', 'HEAD')
            or environ.get('PATH_INFO') != '/healthz' or environ.get('QUERY_STRING')):
        start_response('404 Not Found', [('Content-Length', '0')])
        return [b'']
    status = _status
    body = json.dumps(dict(service='hadar-trade-manager', mode='read_only',
                           account_read_status=status, execution_enabled=False,
                           verified_sections=VERIFIED_SECTIONS if status == 'ACCOUNT_OBSERVED' else ())).encode()
    start_response('200 OK', [('Content-Type', 'application/json'),
                              ('Content-Length', str(len(body))),
                              ('Cache-Control', 'no-store')])
    return [b'' if environ['REQUEST_METHOD'] == 'HEAD' else body]
