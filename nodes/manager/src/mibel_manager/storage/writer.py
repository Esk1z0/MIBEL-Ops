"""Write the consumed Kafka messages into TimescaleDB.

Every method is idempotent (``ON CONFLICT DO NOTHING``), because Kafka delivers at least once: a message
stored just before a crash comes again when the consumer restarts, and must not be stored twice (A-32).

    BatchMessage  ─► store_batch     ─► ingest_batches + observations   (one transaction)
    DlqMessage    ─► store_dlq       ─► dlq_events
    bytes + reason ─► store_rejected ─► rejected_messages

References: A-31, A-32 in docs/06_technical_decisions.md · docs/03_diagrams.md §4.2 and §6.
"""

from __future__ import annotations

from dataclasses import dataclass

import psycopg
from mibel_common.contracts.wire import OBSERVATIONS_CONTRACT, BatchMessage, DlqMessage, ObservationRow, format_time
from psycopg.types.json import Jsonb


# ##################################################################################################
# #######################################     CONSTANTS     ########################################
# ##################################################################################################


# a rejected message keeps at most this many bytes: enough to read why it broke, not a whole payload
MAX_REJECTED_PAYLOAD_BYTES = 64 * 1024

INSERT_BATCH = """
INSERT INTO ingest_batches (batch_id, contract, ingestor, source, dataset, nature, mode, created_at, row_count, lineage)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (batch_id) DO NOTHING
"""
INSERT_OBSERVATION = """
INSERT INTO observations (id, event_time, source, variable, node, available_at, value, unit, batch_id)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT DO NOTHING
"""
INSERT_DLQ = """
INSERT INTO dlq_events (ingestor, source, dataset, rule, created_at, reason, rejected_count, samples)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT ON CONSTRAINT dlq_events_message_key DO NOTHING
"""
INSERT_REJECTED = """
INSERT INTO rejected_messages (topic, kafka_partition, kafka_offset, reason, payload, payload_size)
VALUES (%s, %s, %s, %s, %s, %s)
ON CONFLICT ON CONSTRAINT rejected_messages_position_key DO NOTHING
"""


# ##################################################################################################
# #########################################     TYPES     ##########################################
# ##################################################################################################


@dataclass(frozen=True)
class BatchResult:
    """What storing one batch changed: new rows and rows that were already there (DG-G01)."""

    is_new_batch: bool
    stored_rows: int
    duplicate_rows: int


@dataclass(frozen=True)
class RejectedMessage:
    """A Kafka message that does not follow its contract, with where it came from and why."""

    topic: str
    partition: int
    offset: int
    reason: str
    payload: bytes


# ##################################################################################################
# #######################################     PUBLIC API     #######################################
# ##################################################################################################


class StreamWriter:
    """Store decoded messages on one open connection; the caller owns (opens, closes) the connection."""

    def __init__(self, connection: psycopg.Connection[tuple[object, ...]]) -> None:
        self._connection = connection

    def store_batch(self, message: BatchMessage) -> BatchResult:
        """Store a batch and its rows in one transaction: either the whole batch is stored or nothing."""
        with self._connection.transaction(), self._connection.cursor() as cursor:
            cursor.execute(INSERT_BATCH, _batch_parameters(message))
            is_new_batch = cursor.rowcount == 1
            stored_rows = 0
            if message.rows:
                rows = [_observation_parameters(message, row) for row in message.rows]
                cursor.executemany(INSERT_OBSERVATION, rows)
                stored_rows = cursor.rowcount
        return BatchResult(
            is_new_batch=is_new_batch,
            stored_rows=stored_rows,
            duplicate_rows=len(message.rows) - stored_rows,
        )

    def store_dlq(self, message: DlqMessage) -> bool:
        """Store a DLQ message; return whether it was new."""
        with self._connection.transaction(), self._connection.cursor() as cursor:
            cursor.execute(INSERT_DLQ, _dlq_parameters(message))
            return cursor.rowcount == 1

    def store_rejected(self, rejected: RejectedMessage) -> bool:
        """Store a message that could not be decoded, its payload capped; return whether it was new."""
        with self._connection.transaction(), self._connection.cursor() as cursor:
            cursor.execute(INSERT_REJECTED, _rejected_parameters(rejected))
            return cursor.rowcount == 1


# ##################################################################################################
# ####################################     PRIVATE HELPERS     #####################################
# ##################################################################################################


def _batch_parameters(message: BatchMessage) -> tuple[object, ...]:
    """Return the ``ingest_batches`` values of a batch (decoding only accepts the current contract)."""
    return (
        message.batch_id,
        OBSERVATIONS_CONTRACT,
        message.ingestor,
        message.source,
        message.dataset,
        message.nature.value,
        message.mode.value,
        message.created_at,
        len(message.rows),
        Jsonb(message.lineage),
    )


def _observation_parameters(message: BatchMessage, row: ObservationRow) -> tuple[object, ...]:
    """Return the ``observations`` values of one row of a batch."""
    return (
        row.id,
        row.event_time,
        message.source,
        row.variable,
        row.node,
        row.available_at,
        row.value,
        row.unit,
        message.batch_id,
    )


def _dlq_parameters(message: DlqMessage) -> tuple[object, ...]:
    """Return the ``dlq_events`` values of a DLQ message; samples keep their wire form."""
    samples = [
        [sample.variable, sample.node, format_time(sample.event_time), sample.value, sample.unit]
        for sample in message.samples
    ]
    return (
        message.ingestor,
        message.source,
        message.dataset,
        message.rule,
        message.created_at,
        message.reason,
        message.count,
        Jsonb(samples),
    )


def _rejected_parameters(rejected: RejectedMessage) -> tuple[object, ...]:
    """Return the ``rejected_messages`` values, with the payload cut to ``MAX_REJECTED_PAYLOAD_BYTES``."""
    return (
        rejected.topic,
        rejected.partition,
        rejected.offset,
        rejected.reason,
        rejected.payload[:MAX_REJECTED_PAYLOAD_BYTES],
        len(rejected.payload),
    )
