"""Explicit-migration durable approved-alert transport outbox.

The source owns approval and cancellation facts. Receiver acknowledgement only
advances transport state, never creates a source or exchange fill. Completed
cancellations compact into permanent identity tombstones, so notification
history pruning and process restarts cannot recreate an old occurrence.
"""
import json
from contextlib import contextmanager

import approved_alert_contract as contract
from approved_alert_producer import isolated_records, source_positions, source_open, source_end_ms

TABLE = 'approved_alert_execution_outbox_mainnet'
MAX_PENDING = 8192


def synchronize(conn, source_key, state, now_ms, *, cancellations_only=False):
    """Called inside the existing source transaction; no DDL/commit/network."""
    rows = conn.execute(
        'SELECT occurrence_id,source_position_id,payload_json,source_sequence,canceled '
        'FROM approved_alert_execution_outbox_mainnet WHERE source_key=%s AND NOT canceled',
        (source_key,)).fetchall()
    positions = {p['position_id']: p for p in source_positions(state)}
    records, ids, errors = isolated_records(state, now_ms=now_ms, fence_ms=1)
    if errors:
        print(f'[approved-execution] isolated invalid source occurrences count={len(errors)}', flush=True)
    # The durable row survives removal of source history/intents. Missing or
    # ended source position withdraws the remainder, never closes a venue fill.
    for row in rows:
        # A validated SFF intake acknowledgement completes its one-shot
        # source handoff. NULL + acknowledged sequence + canceled=false is an
        # identity tombstone, not a source cancellation or a venue closure.
        if row['payload_json'] is None:
            continue
        try:
            value = contract.validate(json.loads(row['payload_json']))
            identity = row['occurrence_id']
            if value['occurrence_id'] != identity:
                raise contract.ContractError('APPROVED_OUTBOX_IDENTITY')
            if identity in records and contract.plan_digest(records[identity]) != contract.plan_digest(value):
                # A source rewrite cannot silently replace an admitted plan.
                records.pop(identity, None)
                ids.pop(identity, None)
                raise contract.ContractError('APPROVED_OUTBOX_CONFLICT')
            observed = positions.get(row['source_position_id'])
            if source_open(state, observed):
                continue
            as_of = source_end_ms(state, observed, value)
            if as_of > now_ms:
                raise contract.ContractError('FUTURE_SOURCE_STATE')
            value.update(kind='CANCEL', source_state='CANCELED', source_as_of=contract.iso_ms(as_of),
                         source_sequence=as_of*10+contract.RANK['CANCEL'],
                         cancel_reason='SOURCE_OBSERVATION_ENDED')
            records[identity] = contract.validate(value)
            ids[identity] = row['source_position_id']
        except (ValueError, TypeError, KeyError, ArithmeticError):
            records.pop(row['occurrence_id'], None)
            ids.pop(row['occurrence_id'], None)
            print('[approved-execution] isolated invalid retained occurrence', flush=True)
    # Replaying an unchanged valid source is not new outbox work. Avoid the
    # global admission lock/count for these ordinary per-minute monitor ticks.
    retained = {row['occurrence_id']: row for row in rows}
    for identity in list(records):
        old = retained.get(identity)
        if ((cancellations_only and (old is None or records[identity]['kind'] != 'CANCEL'))
                or (old is not None and old['source_sequence'] >= records[identity]['source_sequence'])):
            records.pop(identity)
            ids.pop(identity, None)
    if not records:
        return False
    # Serialize admission accounting across source scopes. Source locks are
    # taken first and every transaction owns just one source scope, so this
    # global capacity lock cannot introduce an inverse lock acquisition.
    conn.execute("SELECT pg_advisory_xact_lock(hashtext('approved-alert-outbox-capacity-v2'))")
    count = conn.execute('SELECT count(*) AS count FROM approved_alert_execution_outbox_mainnet '
                         'WHERE payload_json IS NOT NULL').fetchone()['count']
    existing = {row['occurrence_id'] for row in conn.execute(
        'SELECT occurrence_id FROM approved_alert_execution_outbox_mainnet '
        'WHERE source_key=%s AND occurrence_id=ANY(%s)', (source_key, list(records))).fetchall()}
    changed = False
    for identity, value in records.items():
        if identity not in existing and count >= MAX_PENDING:
            # Capacity never blocks a cancellation/replay of a retained row.
            # New, unsubmitted approvals fail closed; no source decision rolls
            # back and this record can be retried within its original deadline.
            print('[approved-execution] outbox admission capacity reached', flush=True)
            continue
        raw = json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False)
        row = conn.execute(
            'INSERT INTO approved_alert_execution_outbox_mainnet '
            '(source_key,occurrence_id,source_position_id,payload_json,source_sequence,canceled) '
            'VALUES(%s,%s,%s,%s,%s,%s) '
            'ON CONFLICT(source_key,occurrence_id) DO UPDATE SET '
            'payload_json=EXCLUDED.payload_json,source_sequence=EXCLUDED.source_sequence,'
            'canceled=EXCLUDED.canceled '
            'WHERE NOT approved_alert_execution_outbox_mainnet.canceled '
            'AND approved_alert_execution_outbox_mainnet.payload_json IS NOT NULL '
            'AND EXCLUDED.source_sequence>approved_alert_execution_outbox_mainnet.source_sequence '
            'RETURNING occurrence_id',
            (source_key, identity, ids[identity], raw, value['source_sequence'], value['kind'] == 'CANCEL')).fetchone()
        changed = changed or row is not None
        if row is not None and identity not in existing:
            count += 1
    return changed


class ReadBatch(list):
    """Validated records plus local quarantine IDs; no durable state mutations."""
    def __init__(self):
        super().__init__()
        self.blocked_occurrences = set()
        self.source_errors = 0
        self.complete = True
        self.next_source_offset = 0


def read(conn, source_keys, *, isolate=False):
    result = ReadBatch()
    for key in source_keys:
        rows = conn.execute(
            'SELECT payload_json,occurrence_id FROM approved_alert_execution_outbox_mainnet '
            'WHERE source_key=%s AND acknowledged_sequence<source_sequence '
            'ORDER BY canceled DESC,source_sequence LIMIT %s', (key, MAX_PENDING)).fetchall()
        for row in rows:
            try:
                raw = row['payload_json']
                if not isinstance(raw, str) or len(raw.encode()) > contract.MAX_BYTES:
                    raise contract.ContractError('APPROVED_OUTBOX_PAYLOAD')
                value = contract.validate(json.loads(raw))
                if row.get('occurrence_id', value['occurrence_id']) != value['occurrence_id']:
                    raise contract.ContractError('APPROVED_OUTBOX_IDENTITY')
                result.append(value)
            except (ValueError, TypeError, KeyError, ArithmeticError):
                if not isolate:
                    raise
                # The SQL identity, never the damaged payload, identifies the
                # affected occurrence. Missing identity is a structural failure.
                identity = row.get('occurrence_id')
                if not isinstance(identity, str) or not contract.HEX.fullmatch(identity):
                    raise contract.ContractError('APPROVED_OUTBOX_IDENTITY') from None
                result.blocked_occurrences.add(identity)
                result.source_errors += 1
    return result


def acknowledge(conn, source_keys, value):
    """Exact revision acknowledgement cannot erase a newer cancellation."""
    contract.validate(value)
    complete_handoff = value['kind'] == 'ALERT' and value['family'] == 'sol_sff1361'
    conn.execute(
        'UPDATE approved_alert_execution_outbox_mainnet SET acknowledged_sequence=%s,'
        'payload_json=CASE WHEN canceled OR %s THEN NULL ELSE payload_json END '
        'WHERE source_key=ANY(%s) AND occurrence_id=%s AND source_sequence=%s '
        'AND acknowledged_sequence<source_sequence',
        (value['source_sequence'], complete_handoff, list(source_keys), value['occurrence_id'], value['source_sequence']))


@contextmanager
def source_transaction(connect, database_url):
    """Existing source commit, then wake the existing sender only on outbox work."""
    changed = set()
    with connect(database_url) as conn:
        yield conn, changed
    for key in changed:
        try:
            from experimental_execution_forwarder import notify_source_commit
            notify_source_commit(key)
        except Exception:
            print('[approved-execution] wake unavailable; durable recovery pending', flush=True)


def synchronize_source(conn, key, state, now, changed):
    from experimental_execution_bridge import approved_enabled
    if not approved_enabled():
        return
    conn.execute('SAVEPOINT approved_execution_outbox')
    try:
        if synchronize(conn, key, state, contract.moment_ms(now.isoformat())):
            changed.add(key)
    except Exception:
        conn.execute('ROLLBACK TO SAVEPOINT approved_execution_outbox')
        print('[approved-execution] outbox unavailable; source decision preserved', flush=True)
    finally:
        conn.execute('RELEASE SAVEPOINT approved_execution_outbox')
