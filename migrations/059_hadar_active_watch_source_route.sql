-- Apply explicitly on the collector database after 058. Pass the full keys
-- as the psql variables active_watch_source_key and r2732_source_key.
\set ON_ERROR_STOP on
BEGIN;
SET LOCAL lock_timeout = '2s';
SELECT set_config('hadar_alert_delivery.active_watch_source_key', :'active_watch_source_key', true) AS watch_key,
       set_config('hadar_alert_delivery.r2732_source_key', :'r2732_source_key', true) AS r2732_key
\gset

DO $migration$
DECLARE
    watch_key text := current_setting('hadar_alert_delivery.active_watch_source_key');
    r2732_key text := current_setting('hadar_alert_delivery.r2732_source_key');
BEGIN
    IF watch_key !~ '^selected-six-approved-source-v1:[0-9a-f]{64}$' THEN
        RAISE EXCEPTION 'Expected a full selected-formula source key';
    END IF;
    IF r2732_key !~ '^xrp-r2732-weekdays-lock-cap1-v1:[0-9a-f]{64}$'
       OR NOT EXISTS (SELECT 1 FROM hadar_alert_delivery.source_scope WHERE source_key = r2732_key) THEN
        RAISE EXCEPTION 'Expected the existing dedicated R2732 source key';
    END IF;

    INSERT INTO hadar_alert_delivery.source_scope VALUES (watch_key)
    ON CONFLICT DO NOTHING;

    EXECUTE format($definition$
        CREATE OR REPLACE FUNCTION hadar_alert_delivery.copy_approved_alert() RETURNS trigger
        LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $function$
        DECLARE
            message jsonb;
            family text;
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
            family := message->>'family';
            IF NEW.source_key = %1$L THEN
                IF family IS DISTINCT FROM 'r2732' THEN
                    RETURN NEW;
                END IF;
            ELSIF NEW.source_key = %2$L THEN
                IF family IS NULL OR family NOT IN ('sol_sff1361', 'xrp_liquidity_inverse', 'hype_watch_liq4050') THEN
                    RETURN NEW;
                END IF;
            ELSIF NOT NEW.canceled THEN
                RETURN NEW;
            END IF;

            IF message->>'version' = 'experimental-approved-alert-v2'
               AND message->>'side' = 'SHORT'
               AND message->>'occurrence_id' = NEW.occurrence_id
               AND (message->>'source_sequence')::bigint = NEW.source_sequence
               AND (family, message->>'rule_id', message->>'symbol') IN (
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
        $function$
    $definition$, r2732_key, watch_key);
END
$migration$;

COMMIT;
