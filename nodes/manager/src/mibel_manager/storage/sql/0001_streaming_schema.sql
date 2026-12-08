-- 0001 · Streaming schema of the manager (increment M2).
--
-- Stores the two wire contracts of the ingestor: mibel.observations/1 (one batch → one ingest_batches row
-- and its rows in observations) and mibel.dlq/1 (one message → one dlq_events row). Forecasts are
-- observations whose available_at is the issue time, so there is no forecasts table.
--
-- References: A-31 in docs/06_technical_decisions.md · docs/03_diagrams.md §6 (data model).
-- Forward-only: once applied, this file must never change; add 0002_… instead.

CREATE EXTENSION IF NOT EXISTS timescaledb;


-- ---------------------------------------------------------------------------------------------------
-- Lineage: one row per mibel.observations/1 batch
-- ---------------------------------------------------------------------------------------------------

CREATE TABLE ingest_batches (
    batch_id    text        PRIMARY KEY,
    contract    text        NOT NULL,
    ingestor    text        NOT NULL,
    source      text        NOT NULL,
    dataset     text        NOT NULL,
    nature      text        NOT NULL,
    mode        text        NOT NULL,
    created_at  timestamptz NOT NULL,                -- when the ingestor built the batch
    received_at timestamptz NOT NULL DEFAULT now(),  -- when the manager stored it
    row_count   integer     NOT NULL,
    lineage     jsonb       NOT NULL                 -- connector, requests, gates, counts… as sent
);


-- ---------------------------------------------------------------------------------------------------
-- Point-in-time observations (long format: a new source needs no migration)
-- ---------------------------------------------------------------------------------------------------

CREATE TABLE observations (
    id           text             NOT NULL,  -- sha1(source|variable|node|event_time|available_at)[:16]
    event_time   timestamptz      NOT NULL,  -- start of the period the value refers to
    source       text             NOT NULL,
    variable     text             NOT NULL,
    node         text             NOT NULL,
    available_at timestamptz      NOT NULL,  -- when the value could be known; features never look past it
    value        double precision NOT NULL,
    unit         text             NOT NULL,
    batch_id     text             NOT NULL REFERENCES ingest_batches (batch_id),
    ingested_at  timestamptz      NOT NULL DEFAULT now(),
    -- the hypertable time column must be part of every unique key; the id alone already identifies the row,
    -- so a resent batch is ignored with ON CONFLICT DO NOTHING
    PRIMARY KEY (id, event_time)
);

SELECT create_hypertable('observations', by_range('event_time', INTERVAL '7 days'));

-- point-in-time reads: one series, a time range, the latest value known at a given moment
CREATE INDEX observations_series_idx ON observations (source, variable, node, event_time, available_at);


-- ---------------------------------------------------------------------------------------------------
-- Rejected observations: one row per mibel.dlq/1 message
-- ---------------------------------------------------------------------------------------------------

CREATE TABLE dlq_events (
    dlq_id         bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    ingestor       text        NOT NULL,
    source         text        NOT NULL,
    dataset        text        NOT NULL,
    rule           text        NOT NULL,
    created_at     timestamptz NOT NULL,
    reason         text        NOT NULL,
    rejected_count integer     NOT NULL,
    samples        jsonb       NOT NULL,                 -- up to 3 [variable, node, event_time, value, unit]
    received_at    timestamptz NOT NULL DEFAULT now(),
    -- the message has no id; this natural key makes a resent message a no-op
    CONSTRAINT dlq_events_message_key UNIQUE (ingestor, source, dataset, rule, created_at)
);


-- ---------------------------------------------------------------------------------------------------
-- Read-only access: group role without login; login roles (guest, grafana) join it from storage.roles
-- ---------------------------------------------------------------------------------------------------

-- roles belong to the whole server, not to this database: another database of the same server (a test
-- database, for instance) may have created it already
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'mibel_readonly') THEN
        CREATE ROLE mibel_readonly NOLOGIN;
    END IF;
END
$$;

GRANT USAGE ON SCHEMA public TO mibel_readonly;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO mibel_readonly;
-- tables created by later migrations (run by the same owner role) are readable without a new GRANT
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO mibel_readonly;
