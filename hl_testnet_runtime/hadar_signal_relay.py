"""Independent recipient of the collector's committed approved-alert outbox."""
from contextlib import closing
from datetime import timezone
import http.client
import json
import os
import time

import approved_alert_contract as contract
from . import experimental_plan_intake as intake
from .experimental_account_simulation import ACTIVE_SHORTS
from .experimental_plan_store import encoded

HOST = 'hl-hadar-trade-manager.onrender.com'
SOURCE_DSN_ENV = 'HADAR_SOURCE_DATABASE_URL'
SECRET_ENV = 'HADAR_ALERT_INTAKE_SECRET'
TABLE = 'hadar_alert_delivery.pending'
COLLECTOR_DATABASE = 'crypto_intelligence_db'
COLLECTOR_HOST = 'dpg-d94d641kh4rs73evvih0-a'
BATCH = 16
INTERVAL_SECONDS = 5


def permitted(message, roster=ACTIVE_SHORTS):
    identity = tuple(message.get(key) for key in ('family', 'rule_id', 'symbol', 'side'))
    return contract.is_approved(message) and identity in roster


class Relay:
    def __init__(self, connect, key, *, clock, post=None):
        if not isinstance(key, str) or not intake.HEX.fullmatch(key):
            raise ValueError('HADAR_INTAKE_SECRET_REQUIRED')
        self.connect, self.key, self.clock = connect, key, clock
        self.post = self._post if post is None else post

    def _post(self, raw, headers):
        with closing(http.client.HTTPSConnection(HOST, timeout=4)) as conn:
            conn.request('POST', intake.PATH, body=raw,
                         headers={**headers, 'Content-Type': 'application/json'})
            reply = conn.getresponse()
            body = reply.read(4097)
            if (reply.status != 200 or len(body) > 4096
                    or reply.getheader('Content-Type', '').split(';', 1)[0] != 'application/json'):
                raise ValueError('HADAR_RECEIPT_UNAVAILABLE')
            return intake.decoded(body)

    def tick(self):
        with self.connect() as conn:
            rows = conn.execute(f'''SELECT source_key, occurrence_id, source_sequence,
                original_expiry, payload_json FROM {TABLE}
                WHERE delivered_at IS NULL
                ORDER BY is_cancel DESC, original_expiry >= clock_timestamp() DESC,
                         original_expiry, source_sequence, source_key, occurrence_id LIMIT %s''',
                (BATCH,)).fetchall()
        delivered = 0
        failed = 0
        for key, occurrence, sequence, expiry, payload in rows:
            try:
                message = contract.validate(intake.decoded(payload.encode()))
                if (not permitted(message) or message['occurrence_id'] != occurrence
                        or message['source_sequence'] != sequence
                        or contract.moment_ms(message['expires_at']) != contract.moment_ms(expiry.astimezone(timezone.utc).isoformat())):
                    raise ValueError('HADAR_SOURCE_IDENTITY_MISMATCH')
                raw = encoded(message).encode()
                stamp = str(self.clock() // 1000)
                receipt = self.post(raw, {'X-Plan-Timestamp': stamp,
                    'X-Plan-Signature': intake.signature(self.key, stamp, raw)})
                if (receipt.get('recipient') != 'hadar' or receipt.get('occurrence_id') != occurrence
                        or receipt.get('source_sequence') != sequence
                        or receipt.get('record_only') is not True
                        or receipt.get('status') not in ('RECORDED', 'DUPLICATE')):
                    raise ValueError('EXACT_HADAR_DURABLE_RECEIPT_REQUIRED')
                with self.connect() as conn:
                    updated = conn.execute(f'''UPDATE {TABLE} SET delivered_at = clock_timestamp()
                        WHERE source_key=%s AND occurrence_id=%s AND source_sequence=%s
                          AND delivered_at IS NULL''', (key, occurrence, sequence)).rowcount
                delivered += updated
            except Exception:
                failed += 1
        return dict(component='hadar_signal_relay', inspected=len(rows), delivered=delivered, failed=failed)


def main(env=None):
    env = os.environ if env is None else env
    if env.get('HADAR_ALERT_RELAY_MODE') != 'approved_alerts_v1':
        return
    import psycopg
    from urllib.parse import urlsplit

    try:
        dsn = env[SOURCE_DSN_ENV]
        parsed = urlsplit(dsn)
        if (parsed.scheme not in ('postgresql', 'postgres') or parsed.hostname != COLLECTOR_HOST
                or parsed.path != '/' + COLLECTOR_DATABASE or parsed.port not in (None, 5432)
                or not parsed.username or not parsed.password or parsed.query or parsed.fragment):
            raise ValueError()
        relay = Relay(lambda: psycopg.connect(dsn, sslmode='require', connect_timeout=4,
            options='-c statement_timeout=2000 -c lock_timeout=500'),
            env[SECRET_ENV], clock=lambda:time.time_ns() // 1_000_000)
    except (ValueError, KeyError):
        raise SystemExit('HADAR_ALERT_RELAY_CONFIGURATION_REQUIRED') from None
    while True:
        try:
            result = relay.tick()
        except Exception:
            result = dict(component='hadar_signal_relay', status='DATABASE_UNAVAILABLE')
        if result.get('inspected', 1):
            print(json.dumps(result), flush=True)
        time.sleep(INTERVAL_SECONDS)


if __name__ == '__main__':
    main()
