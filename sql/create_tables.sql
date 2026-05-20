-- ============================================================================
-- Workshop 3 — Streaming ETL: Database Schema
-- ============================================================================
-- This script creates the analytical model for the streaming inference
-- pipeline. It is auto-loaded by docker-entrypoint-initdb.d on first start.
--
-- Tables:
--   * raw_happiness_events  -> raw Kafka payload (traceability/audit)
--   * dim_country           -> country dimension
--   * dim_date              -> date dimension (year-level granularity)
--   * fact_predictions      -> ML prediction results linked to raw events
--
-- A view dim_raw_event is provided as a logical dimension over the raw table.
-- ============================================================================

CREATE TABLE IF NOT EXISTS raw_happiness_events (
    raw_event_id      BIGSERIAL PRIMARY KEY,
    payload           JSONB NOT NULL,
    received_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    processing_status TEXT NOT NULL CHECK (
        processing_status IN ('VALID', 'INVALID_SCHEMA', 'INVALID_VALUES', 'PREDICTION_ERROR', 'PENDING')
    ),
    error_message     TEXT
);

CREATE INDEX IF NOT EXISTS idx_raw_status   ON raw_happiness_events (processing_status);
CREATE INDEX IF NOT EXISTS idx_raw_received ON raw_happiness_events (received_at);

CREATE TABLE IF NOT EXISTS dim_country (
    country_id   SERIAL PRIMARY KEY,
    country_name TEXT NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS dim_date (
    date_id   SERIAL PRIMARY KEY,
    full_date DATE NOT NULL UNIQUE,
    year      INT  NOT NULL,
    month     INT  NOT NULL,
    day       INT  NOT NULL
);

CREATE TABLE IF NOT EXISTS fact_predictions (
    prediction_id        BIGSERIAL PRIMARY KEY,
    raw_event_id         BIGINT NOT NULL REFERENCES raw_happiness_events (raw_event_id),
    country_id           INT    NOT NULL REFERENCES dim_country (country_id),
    date_id              INT    NOT NULL REFERENCES dim_date    (date_id),
    actual_score         DOUBLE PRECISION,
    predicted_score      DOUBLE PRECISION NOT NULL,
    prediction_error     DOUBLE PRECISION,
    prediction_timestamp TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_fact_country ON fact_predictions (country_id);
CREATE INDEX IF NOT EXISTS idx_fact_date    ON fact_predictions (date_id);
CREATE INDEX IF NOT EXISTS idx_fact_ts      ON fact_predictions (prediction_timestamp);

CREATE OR REPLACE VIEW dim_raw_event AS
SELECT raw_event_id, payload, received_at, processing_status, error_message
FROM raw_happiness_events;
