"""Account-bound signing for the Hadar execution candidate."""
from copy import deepcopy
from uuid import uuid4

import approved_alert_contract as contract
from hyperliquid.utils.signing import sign_l1_action

from . import card_lifecycle as life, checks, filled_quantity_dispatch as wire
from . import experimental_account_simulation as accounts
from .experimental_execution_runtime import _remaining, _source_active
from .experimental_execution_state import StateError
from .experimental_live_dispatch import _signature
from .hadar_release_observation import linked_wallet
from .hadar_signal_relay import permitted
from .request_budget import BudgetError


class HadarDispatchError(StateError):
    """A redacted local refusal before any exchange write."""


class SignerLinkReadError(HadarDispatchError):
    """The read failed before any signature claim or exchange write."""
    def __init__(self, error):
        self.http_status = getattr(error, 'http_status', None)
        self.retry_after = getattr(error, 'retry_after', None)
        self.transient = False
        if isinstance(error, BudgetError):
            reason = f'HADAR_SIGNER_LINK_{error}'
        elif type(self.http_status) is int and 400 <= self.http_status <= 599:
            reason = f'HADAR_SIGNER_LINK_HTTP_{self.http_status}'
            self.transient = 500 <= self.http_status
        elif isinstance(error, checks.Blocked) and str(error) == 'READ_UNAVAILABLE':
            reason = 'HADAR_SIGNER_LINK_TRANSPORT_UNAVAILABLE'
            self.transient = True
        elif isinstance(error, checks.Blocked) and str(error) in ('INVALID_RESPONSE', 'RESPONSE_BOUND_EXCEEDED'):
            reason = f'HADAR_SIGNER_LINK_{error}'
        else:
            reason = 'HADAR_SIGNER_LINK_UNAVAILABLE'
        super().__init__(reason)


def request_expires_at(request):
    expires = request['nonce'] + 15_000
    if request['proposal']['operation'] == 'ENTRY':
        expires = min(expires, contract.moment_ms(request['proposal']['source_expires_at']))
    return expires


def _action(state, request, account, now):
    proposal = request['proposal']
    cid = proposal['card_id']
    source = state['sources'][cid]
    trade = state['trades'][cid]
    action = wire.canonical_wire_action(proposal['action'])
    side = trade['side']
    role = 'long_account' if side == 'LONG' else 'short_account'
    if (state['account_policy']['recipient'] != 'hadar'
            or state['routes'][role] != account
            or any(value != account for value in (trade['account'], proposal['account']))
            or proposal['role'] != role or side != trade['source']['side']
            or proposal['symbol'] != trade['symbol'] or trade['symbol'] != trade['source']['symbol']
            or not permitted(trade['source'], accounts.HADAR_MAINNET_IDENTITIES)):
        raise HadarDispatchError('HADAR_EXACT_ACCOUNT_AND_FORMULA_REQUIRED')
    if proposal['operation'] == 'ENTRY':
        if (source['source']['side'] != side or source['source']['rule_id'] != trade['source']['rule_id']
                or not accounts.allows(state, source['source']) or not _source_active(source, now)
                or proposal['source_expires_at'] != source['source']['expires_at']
                or action['type'] != 'order' or trade['entry_request'] != request['request_id']
                or wire.requested_order(action)['a'] != trade['asset']['index']
                or wire.requested_order(action)['r'] is not False
                or wire.requested_order(action)['b'] is not (side == 'LONG')):
            raise HadarDispatchError('HADAR_ENTRY_AUTHORITY_NOT_CURRENT')
    else:
        oid = None
        if action['type'] == 'cancel':
            oid = str(action['cancels'][0]['o'])
        if action['type'] == 'batchModify':
            oid = str(action['modifies'][0]['oid'])
        if oid is not None and trade['orders'].get(oid, {}).get('status') != 'OPEN':
            raise HadarDispatchError('HADAR_OWNED_OPEN_ORDER_REQUIRED')
        if action['type'] != 'cancel':
            order = wire.requested_order(action)
            if (proposal['leg'] not in ('STOP', 'TAKE_PROFIT') or order['r'] is not True
                    or order['a'] != trade['asset']['index'] or order['b'] is not (side == 'SHORT')
                    or life.number(order['s']) != _remaining(trade)):
                raise HadarDispatchError('HADAR_EXACT_OWNED_PROTECTION_QUANTITY_REQUIRED')
    return action


def signed_payload(store, observer, request, owner, *, entries_enabled,
                   claim_token=None, expected_revision=None):
    """Build one exact short-lived envelope from a committed attempt.

    The caller supplies the account observation and owns transport. A
    committed signature claim survives a restart or an unknown send.
    """
    if request['proposal']['operation'] == 'ENTRY' and entries_enabled is not True:
        raise HadarDispatchError('HADAR_ENTRIES_DISABLED')
    owner.verify()
    expires = request_expires_at(request)
    if not request['attempt_at_ms'] <= observer.now() < expires:
        raise HadarDispatchError('HADAR_DURABLE_REQUEST_EXPIRED')
    try:
        info = observer.info if request['proposal']['operation'] == 'ENTRY' else observer.protection_info
        status, wallet = linked_wallet(observer.env, observer.account, info,
            wallet_from_key=observer.wallet_from_key)
    except Exception as exc:
        raise SignerLinkReadError(exc) from None
    if wallet is None:
        raise HadarDispatchError(status)
    token = claim_token or uuid4().hex
    life.ident(token, r'[0-9a-f]{32}')

    def claim(state):
        now = observer.now()
        if expected_revision is not None and state['revision'] != expected_revision:
            raise HadarDispatchError('CONCURRENT_OBSERVATION_RELOAD_REQUIRED')
        current = state['requests'].get(request['request_id'])
        if (current != request or current['phase'] != 'OUTCOME_UNKNOWN'
                or current.get('reply') is not None or current.get('observed_oid') is not None
                or 'operational_retirement' in current or 'hadar_signature_claim_at_ms' in current):
            raise HadarDispatchError('HADAR_EXACT_UNCLAIMED_REQUEST_REQUIRED')
        if not request['attempt_at_ms'] <= now < expires:
            raise HadarDispatchError('HADAR_DURABLE_REQUEST_EXPIRED')
        action = _action(state, request, observer.account, now)
        current['hadar_signature_claim_at_ms'] = now
        current['hadar_signature_claim'] = token
        return action

    action = store.mutate(claim)
    owner.verify()
    if observer.now() >= expires:
        raise HadarDispatchError('HADAR_DURABLE_REQUEST_EXPIRED')
    try:
        signature = _signature(sign_l1_action(wallet, deepcopy(action), None,
            request['nonce'], expires, True))
    except Exception:
        raise HadarDispatchError('HADAR_LOCAL_SIGNING_FAILED') from None
    return dict(action=action, nonce=request['nonce'], expiresAfter=expires, signature=signature)
