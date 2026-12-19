"""StreamWriter: idempotent storage of batches, DLQ messages and rejected messages (A-32)."""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import replace
from datetime import datetime, timezone

import psycopg
import pytest
from mibel_common.contracts.wire import (
    BatchMessage,
    CaptureMode,
    DlqMessage,
    DlqSample,
    Nature,
    ObservationRow,
    make_row,
)
from psycopg import sql

from mibel_manager.settings import DatabaseSettings
from mibel_manager.storage.writer import MAX_REJECTED_PAYLOAD_BYTES, RejectedMessage, StreamWriter


UTC = timezone.utc
SOURCE = "synthetic"


def _at(day: int, hour: int) -> datetime:
    """Return a UTC time in December 2026."""
    return datetime(2026, 12, day, hour, tzinfo=UTC)


def _row(variable: str, hour: int) -> ObservationRow:
    """Return a valid row of the synthetic source."""
    return make_row(SOURCE, variable, "ES", _at(1, hour), _at(1, hour + 1), 100.0 + hour, "MW")


def _batch(batch_id: str, rows: list[ObservationRow]) -> BatchMessage:
    """Return a batch message carrying ``rows``."""
    return BatchMessage(
        batch_id=batch_id,
        ingestor="test-ingestor",
        source=SOURCE,
        dataset="demand",
        nature=Nature.OBSERVATION,
        mode=CaptureMode.LIVE,
        created_at=_at(1, 12),
        lineage={"connector": "synthetic@1", "counts": {"sent": len(rows)}},
        rows=rows,
    )


def _dlq() -> DlqMessage:
    """Return a DLQ message with one sample."""
    return DlqMessage(
        ingestor="test-ingestor",
        source=SOURCE,
        dataset="demand",
        rule="DG-E05",
        reason="value out of range",
        count=4,
        samples=[DlqSample("demand", "ES", _at(1, 10), -5.0, "MW")],
        created_at=_at(1, 12),
    )


@pytest.fixture
def connection(migrated_database: DatabaseSettings) -> Iterator[psycopg.Connection[tuple[object, ...]]]:
    """Return an autocommit connection to a migrated throwaway database."""
    with psycopg.connect(**migrated_database.connection_kwargs(), autocommit=True) as connection:
        yield connection


def _count(connection: psycopg.Connection[tuple[object, ...]], table: str) -> int:
    """Return the number of rows of ``table``."""
    row = connection.execute(sql.SQL("SELECT count(*) FROM {}").format(sql.Identifier(table))).fetchone()
    assert row is not None
    return int(str(row[0]))


# ##################################################################################################
# #######################################     BATCHES     ##########################################
# ##################################################################################################


def test_a_batch_stores_its_lineage_and_rows(connection: psycopg.Connection[tuple[object, ...]]) -> None:
    result = StreamWriter(connection).store_batch(_batch("batch-1", [_row("demand", 10), _row("demand", 11)]))
    assert (result.is_new_batch, result.stored_rows, result.duplicate_rows) == (True, 2, 0)
    stored = connection.execute("SELECT contract, row_count, lineage FROM ingest_batches").fetchone()
    assert stored == ("mibel.observations/1", 2, {"connector": "synthetic@1", "counts": {"sent": 2}})
    assert _count(connection, "observations") == 2


def test_a_resent_batch_stores_nothing_new(connection: psycopg.Connection[tuple[object, ...]]) -> None:
    writer = StreamWriter(connection)
    batch = _batch("batch-1", [_row("demand", 10), _row("demand", 11)])
    writer.store_batch(batch)
    result = writer.store_batch(batch)
    assert (result.is_new_batch, result.stored_rows, result.duplicate_rows) == (False, 0, 2)
    assert _count(connection, "observations") == 2


def test_rows_already_sent_in_another_batch_count_as_duplicates(
    connection: psycopg.Connection[tuple[object, ...]],
) -> None:
    writer = StreamWriter(connection)
    writer.store_batch(_batch("batch-1", [_row("demand", 10)]))
    result = writer.store_batch(_batch("batch-2", [_row("demand", 10), _row("demand", 11)]))
    assert (result.is_new_batch, result.stored_rows, result.duplicate_rows) == (True, 1, 1)


def test_an_empty_batch_keeps_its_lineage(connection: psycopg.Connection[tuple[object, ...]]) -> None:
    result = StreamWriter(connection).store_batch(_batch("batch-empty", []))
    assert (result.is_new_batch, result.stored_rows) == (True, 0)
    assert _count(connection, "ingest_batches") == 1


def test_a_failing_row_stores_nothing_of_its_batch(connection: psycopg.Connection[tuple[object, ...]]) -> None:
    # decoding prevents this; the test only proves the batch and its rows share one transaction
    broken = replace(_row("demand", 11), unit=None)  # type: ignore[arg-type]
    with pytest.raises(psycopg.errors.NotNullViolation):
        StreamWriter(connection).store_batch(_batch("batch-1", [_row("demand", 10), broken]))
    assert _count(connection, "ingest_batches") == 0
    assert _count(connection, "observations") == 0


# ##################################################################################################
# ###################################     DLQ AND REJECTED     #####################################
# ##################################################################################################


def test_a_resent_dlq_message_is_stored_once(connection: psycopg.Connection[tuple[object, ...]]) -> None:
    writer = StreamWriter(connection)
    assert writer.store_dlq(_dlq()) is True
    assert writer.store_dlq(_dlq()) is False
    samples = connection.execute("SELECT rejected_count, samples FROM dlq_events").fetchone()
    assert samples == (4, [["demand", "ES", "2026-12-01T10:00:00Z", -5.0, "MW"]])


def test_a_rejected_message_is_stored_once_with_its_payload_capped(
    connection: psycopg.Connection[tuple[object, ...]],
) -> None:
    writer = StreamWriter(connection)
    payload = b"x" * (MAX_REJECTED_PAYLOAD_BYTES + 10)
    rejected = RejectedMessage("mibel.raw.synthetic", 0, 42, "message is not JSON", payload)
    assert writer.store_rejected(rejected) is True
    assert writer.store_rejected(rejected) is False
    stored = connection.execute("SELECT length(payload), payload_size, reason FROM rejected_messages").fetchone()
    assert stored == (MAX_REJECTED_PAYLOAD_BYTES, MAX_REJECTED_PAYLOAD_BYTES + 10, "message is not JSON")
