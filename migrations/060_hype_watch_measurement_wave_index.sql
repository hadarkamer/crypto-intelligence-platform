-- Apply explicitly outside a transaction before deploying the Watch collector.
\set ON_ERROR_STOP on
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_watch_hype_measurement_wave
    ON public.research_watch_scan_measurements
    (measurement_version, consumer_version, (payload #>> '{membership,btc_parent_movement_id}'))
    WHERE symbol = 'HYPE' AND (payload #>> '{membership,btc_parent_movement_id}') IS NOT NULL;

DO $verify$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_index WHERE
        indexrelid = 'public.idx_watch_hype_measurement_wave'::regclass AND indisready AND indisvalid) THEN
        RAISE EXCEPTION 'HYPE Watch wave index is not ready';
    END IF;
END
$verify$;
