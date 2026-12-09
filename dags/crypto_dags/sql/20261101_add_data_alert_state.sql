-- Apply once before enabling monitors; no changes to OHLCV data.
BEGIN;
CREATE SCHEMA IF NOT EXISTS monitoring;
CREATE TABLE IF NOT EXISTS monitoring.data_alert_state (
    check_id TEXT NOT NULL,
    dataset TEXT NOT NULL,
    entity_key TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('ok', 'missing', 'pending', 'inactive')),
    checked_at TIMESTAMPTZ NOT NULL,
    details JSONB NOT NULL DEFAULT '{}'::jsonb,
    last_notified_at TIMESTAMPTZ,
    last_notified_status TEXT CHECK (last_notified_status IN ('ok', 'missing')),
    last_notified_run_id TEXT,
    PRIMARY KEY (check_id, dataset, entity_key)
);
COMMIT;
