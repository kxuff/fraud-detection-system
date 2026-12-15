\set ON_ERROR_STOP on
\getenv sync_password SYNC_PASSWORD
\getenv dashboard_password DASHBOARD_PASSWORD
BEGIN;
CREATE ROLE fraud_sync LOGIN PASSWORD :'sync_password';
CREATE ROLE fraud_dashboard LOGIN PASSWORD :'dashboard_password';
REVOKE ALL ON DATABASE fraud FROM PUBLIC;
GRANT CONNECT ON DATABASE fraud TO fraud_sync, fraud_dashboard;
GRANT TEMPORARY ON DATABASE fraud TO fraud_sync;
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
ALTER ROLE fraud_dashboard SET default_transaction_read_only = on;
ALTER ROLE fraud_dashboard SET statement_timeout = '3s';

CREATE TABLE predictions (
    event_id text NOT NULL,
    run_id text NOT NULL,
    transaction_id text NOT NULL,
    customer_id text NOT NULL,
    terminal_id text NOT NULL,
    transaction_time timestamptz NOT NULL,
    amount double precision NOT NULL CHECK (amount >= 0 AND amount < 'Infinity'),
    emitted_at timestamptz,
    feature_computed_at timestamptz,
    feature_version text NOT NULL,
    fraud_probability double precision NOT NULL CHECK (fraud_probability BETWEEN 0 AND 1),
    predicted_label integer NOT NULL CHECK (predicted_label IN (0, 1)),
    threshold double precision NOT NULL CHECK (threshold BETWEEN 0 AND 1),
    model_version text NOT NULL,
    predicted_at timestamptz NOT NULL,
    latency_ms double precision,
    inference_mode text NOT NULL CHECK (inference_mode IN ('backfill', 'streaming')),
    event_date date NOT NULL CHECK (event_date = (transaction_time AT TIME ZONE 'UTC')::date),
    PRIMARY KEY (run_id, transaction_id, feature_version, model_version),
    CHECK (predicted_label = (fraud_probability >= threshold)::int),
    CHECK (latency_ms IS NULL OR
           (inference_mode = 'streaming' AND latency_ms >= 0 AND latency_ms < 'Infinity'))
);
CREATE INDEX predictions_recent ON predictions
    (run_id, model_version, predicted_at DESC, transaction_time DESC, transaction_id DESC);
CREATE INDEX predictions_alerts ON predictions
    (run_id, model_version, predicted_at DESC, transaction_time DESC, transaction_id DESC)
    WHERE predicted_label = 1;

CREATE TABLE prediction_sources (
    object_key text PRIMARY KEY,
    etag text NOT NULL,
    source_rows integer NOT NULL,
    synced_at timestamptz NOT NULL DEFAULT now()
);

-- Keep the one-second dashboard refresh independent of transaction volume.
CREATE TABLE prediction_totals (
    run_id text NOT NULL,
    model_version text NOT NULL,
    inference_mode text NOT NULL,
    scored bigint NOT NULL,
    alerts bigint NOT NULL,
    latency_sum double precision NOT NULL,
    latency_count bigint NOT NULL,
    latest timestamptz NOT NULL,
    PRIMARY KEY (run_id, model_version, inference_mode)
);
GRANT SELECT, INSERT ON predictions, prediction_sources TO fraud_sync;
GRANT SELECT, INSERT, UPDATE ON prediction_totals TO fraud_sync;
GRANT SELECT ON predictions, prediction_totals TO fraud_dashboard;
COMMIT;
