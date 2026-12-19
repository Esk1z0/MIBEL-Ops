"""Migration 0001: the streaming schema behaves as the consumer and the read-only roles need (A-31)."""

from __future__ import annotations

from collections.abc import Callable, Iterator
from datetime import timedelta

import psycopg
import pytest
from psycopg import sql

from mibel_manager.settings import DatabaseSettings
from mibel_manager.storage.migrations import Migrator, discover_migrations


BATCH_ID = "b1b2b3b4b5b6b7b8"
OBSERVATION_ID = "0123456789abcdef"
EVENT_TIME = "2026-12-01T10:00:00Z"
AVAILABLE_AT = "2026-12-01T10:20:00Z"

INSERT_BATCH = """
INSERT INTO ingest_batches (batch_id, contract, ingestor, source, dataset, nature, mode, created_at, row_count, lineage)
VALUES (%s, 'mibel.observations/1', 'test-ingestor', 'esios', 'demand', 'observation', 'live', now(), 1, '{}')
"""
INSERT_OBSERVATION = """
INSERT INTO observations (id, event_time, source, variable, node, available_at, value, unit, batch_id)
VALUES (%s, %s, 'esios', 'demand', 'ES', %s, 25000.0, 'MW', %s)
ON CONFLICT DO NOTHING
"""
INSERT_DLQ = """
INSERT INTO dlq_events (ingestor, source, dataset, rule, created_at, reason, rejected_count, samples)
VALUES ('test-ingestor', 'esios', 'demand', 'DG-E05', '2026-12-01T10:00:00Z', 'out of range', 2, '[]')
ON CONFLICT ON CONSTRAINT dlq_events_message_key DO NOTHING
"""


@pytest.fixture
def connection(empty_database: DatabaseSettings) -> Iterator[psycopg.Connection[tuple[object, ...]]]:
    """Apply the packaged migrations to an empty database and return an autocommit connection to it."""
    Migrator(empty_database, discover_migrations()).apply_pending()
    with psycopg.connect(**empty_database.connection_kwargs(), autocommit=True) as connection:
        yield connection


def _count(connection: psycopg.Connection[tuple[object, ...]], table: str) -> int:
    """Return the number of rows of ``table``."""
    row = connection.execute(sql.SQL("SELECT count(*) FROM {}").format(sql.Identifier(table))).fetchone()
    assert row is not None
    return int(str(row[0]))


def _insert_observation(connection: psycopg.Connection[tuple[object, ...]], event_time: str = EVENT_TIME) -> None:
    """Insert the test observation of ``BATCH_ID``."""
    connection.execute(INSERT_OBSERVATION, (OBSERVATION_ID, event_time, AVAILABLE_AT, BATCH_ID))


# ##################################################################################################
# ######################################     STRUCTURE     #########################################
# ##################################################################################################


def test_observations_is_a_hypertable_with_seven_day_chunks(connection: psycopg.Connection[tuple[object, ...]]) -> None:
    row = connection.execute(
        "SELECT column_name, time_interval FROM timescaledb_information.dimensions "
        "WHERE hypertable_name = 'observations'"
    ).fetchone()
    assert row == ("event_time", timedelta(days=7))


def test_the_migration_can_run_when_the_role_already_exists(make_database: Callable[[], DatabaseSettings]) -> None:
    # mibel_readonly belongs to the server: a second database (or a rebuilt one) finds it already created
    Migrator(make_database(), discover_migrations()).apply_pending()
    applied = Migrator(make_database(), discover_migrations()).apply_pending()
    assert [migration.version for migration in applied] == [1, 2]


# ##################################################################################################
# #######################################     WRITES     ###########################################
# ##################################################################################################


def test_a_resent_observation_is_ignored(connection: psycopg.Connection[tuple[object, ...]]) -> None:
    connection.execute(INSERT_BATCH, (BATCH_ID,))
    _insert_observation(connection)
    _insert_observation(connection)
    assert _count(connection, "observations") == 1


def test_an_observation_needs_its_batch(connection: psycopg.Connection[tuple[object, ...]]) -> None:
    with pytest.raises(psycopg.errors.ForeignKeyViolation):
        _insert_observation(connection)


def test_available_at_is_required(connection: psycopg.Connection[tuple[object, ...]]) -> None:
    connection.execute(INSERT_BATCH, (BATCH_ID,))
    with pytest.raises(psycopg.errors.NotNullViolation):
        connection.execute(INSERT_OBSERVATION, (OBSERVATION_ID, EVENT_TIME, None, BATCH_ID))


def test_a_resent_dlq_message_is_ignored(connection: psycopg.Connection[tuple[object, ...]]) -> None:
    connection.execute(INSERT_DLQ)
    connection.execute(INSERT_DLQ)
    assert _count(connection, "dlq_events") == 1


# ##################################################################################################
# ####################################     READ-ONLY ROLE     ######################################
# ##################################################################################################


def test_the_readonly_role_reads_every_table_including_new_chunks(
    connection: psycopg.Connection[tuple[object, ...]],
) -> None:
    connection.execute(INSERT_BATCH, (BATCH_ID,))
    # a week after the first row: a chunk created after the GRANT must be readable too
    _insert_observation(connection, "2026-12-09T10:00:00Z")
    connection.execute("SET ROLE mibel_readonly")
    for table in ("observations", "ingest_batches", "dlq_events", "rejected_messages", "schema_migrations"):
        connection.execute(sql.SQL("SELECT * FROM {}").format(sql.Identifier(table))).fetchall()


def test_the_readonly_role_cannot_write(connection: psycopg.Connection[tuple[object, ...]]) -> None:
    connection.execute("SET ROLE mibel_readonly")
    with pytest.raises(psycopg.errors.InsufficientPrivilege):
        connection.execute(INSERT_BATCH, (BATCH_ID,))
