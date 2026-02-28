-- Migration: 001_create_events_table
-- Creates the target events table with indexes optimised for streaming ingestion.

BEGIN;

CREATE TABLE IF NOT EXISTS events (
    id              BIGSERIAL       PRIMARY KEY,
    event_id        TEXT            NOT NULL,
    event_type      TEXT            NOT NULL,
    user_id         TEXT,
    payload         JSONB           NOT NULL DEFAULT '{}',
    payload_hash    CHAR(64)        NOT NULL,            -- SHA-256 hex
    occurred_at     TIMESTAMPTZ     NOT NULL,
    processed_at    TIMESTAMPTZ     NOT NULL DEFAULT NOW(),
    kafka_topic     TEXT,
    kafka_partition SMALLINT,
    kafka_offset    BIGINT,

    CONSTRAINT uq_events_event_id UNIQUE (event_id)
);

-- Lookup by type and time range (most common analytics query)
CREATE INDEX IF NOT EXISTS idx_events_type_occurred
    ON events (event_type, occurred_at DESC);

-- Lookup by user
CREATE INDEX IF NOT EXISTS idx_events_user_id
    ON events (user_id)
    WHERE user_id IS NOT NULL;

-- Lookup by Kafka position (useful for reprocessing)
CREATE INDEX IF NOT EXISTS idx_events_kafka_position
    ON events (kafka_topic, kafka_partition, kafka_offset);

-- Payload full-text / GIN index for ad-hoc JSONB queries
CREATE INDEX IF NOT EXISTS idx_events_payload_gin
    ON events USING GIN (payload);

COMMENT ON TABLE events IS
    'Raw streaming events consumed from Kafka. Partitioned by month in production.';

COMMIT;
