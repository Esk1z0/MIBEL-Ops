-- 0002 · Kafka messages the consumer could not decode (increment M3).
--
-- A message that is not valid UTF-8 JSON, names an unknown contract, or has one bad field or row is kept
-- here with its position in Kafka and the reason, and the consumer moves on (A-32). The payload is capped
-- so one oversized message cannot fill the disk; payload_size keeps the original length.
--
-- References: A-32 in docs/06_technical_decisions.md · docs/03_diagrams.md §4.2 and §6.
-- Forward-only: once applied, this file must never change; add 0003_… instead.

CREATE TABLE rejected_messages (
    rejected_id     bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    topic           text        NOT NULL,
    kafka_partition integer     NOT NULL,
    kafka_offset    bigint      NOT NULL,
    reason          text        NOT NULL,
    payload         bytea       NOT NULL,                -- first bytes of the message value (cap in the consumer)
    payload_size    integer     NOT NULL,                -- full length of the message value
    received_at     timestamptz NOT NULL DEFAULT now(),
    -- a message redelivered after a crash (offset not committed yet) is stored once
    CONSTRAINT rejected_messages_position_key UNIQUE (topic, kafka_partition, kafka_offset)
);

-- 0001 set default privileges for tables created by the owner role; this grant also covers a database
-- whose tables were created by another role
GRANT SELECT ON rejected_messages TO mibel_readonly;
