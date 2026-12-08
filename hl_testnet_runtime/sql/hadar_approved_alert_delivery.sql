-- Apply explicitly on the collector PostgreSQL. The existing sender and its
-- acknowledgements keep the original outbox. No historical signal is copied.
BEGIN;
SET LOCAL lock_timeout = '2s';
CREATE SCHEMA hadar_alert_delivery;
REVOKE ALL ON SCHEMA hadar_alert_delivery FROM PUBLIC;

-- Populate with the exact keys resolved from the active collector's
-- configured subscriptions before enabling the relay. No wildcard scope.
CREATE TABLE hadar_alert_delivery.source_scope (source_key text PRIMARY KEY);

CREATE TABLE hadar_alert_delivery.pending (
    source_key text NOT NULL,
    occurrence_id text NOT NULL,
    source_sequence bigint NOT NULL,
    original_expiry timestamptz NOT NULL,
    is_cancel boolean NOT NULL,
    payload_json text NOT NULL,
    delivered_at timestamptz,
    PRIMARY KEY(source_key, occurrence_id, source_sequence)
);

CREATE INDEX hadar_alert_delivery_undelivered
ON hadar_alert_delivery.pending(is_cancel DESC, original_expiry, source_sequence)
WHERE delivered_at IS NULL;

CREATE FUNCTION hadar_alert_delivery.copy_approved_alert() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
DECLARE
    message jsonb;
BEGIN
    IF NEW.payload_json IS NULL OR NOT EXISTS (
        SELECT 1 FROM hadar_alert_delivery.source_scope WHERE source_key = NEW.source_key
    ) THEN
        RETURN NEW;
    END IF;
    IF TG_OP = 'UPDATE' THEN
        IF OLD.source_sequence >= NEW.source_sequence THEN
            RETURN NEW;
        END IF;
    END IF;
    message := NEW.payload_json::jsonb;
    IF message->>'version' = 'experimental-approved-alert-v2'
       AND message->>'side' = 'SHORT'
       AND message->>'occurrence_id' = NEW.occurrence_id
       AND (message->>'source_sequence')::bigint = NEW.source_sequence
       AND (message->>'family', message->>'rule_id', message->>'symbol') IN (
           ('r2732', 'R2732_XRP_SHORT_NY_WEEKDAYS_LOCK', 'XRP'),
           ('xrp_liquidity_inverse', 'XRP_LIQUIDITY_RAW_INVERSE', 'XRP'),
           ('sol_sff1361', 'SFF1361_SOL_RECENT', 'SOL'),
           ('hype_watch_liq4050', 'HYPE_WATCH_LIQ4050_24H_INVERSE', 'HYPE')
       ) THEN
        INSERT INTO hadar_alert_delivery.pending
            (source_key, occurrence_id, source_sequence, original_expiry, is_cancel, payload_json)
            VALUES (NEW.source_key, NEW.occurrence_id, NEW.source_sequence,
                    (message->>'expires_at')::timestamptz, NEW.canceled, NEW.payload_json)
            ON CONFLICT DO NOTHING;
    END IF;
    RETURN NEW;
END
$$;
REVOKE ALL ON FUNCTION hadar_alert_delivery.copy_approved_alert() FROM PUBLIC;

CREATE TRIGGER hadar_copy_approved_alert AFTER INSERT OR UPDATE OF source_sequence
ON public.approved_alert_execution_outbox_mainnet
FOR EACH ROW EXECUTE FUNCTION hadar_alert_delivery.copy_approved_alert();

COMMIT;
