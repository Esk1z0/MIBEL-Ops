"""Migrations: discovery rules for the SQL files, and the migrator against a temporary database."""

from __future__ import annotations

from pathlib import Path

import psycopg
import pytest

from mibel_manager.settings import DatabaseSettings
from mibel_manager.storage.migrations import (
    SQL_DIRECTORY,
    MigrationError,
    MigrationState,
    Migrator,
    discover_migrations,
)


CREATE_ALPHA = "CREATE TABLE alpha (id integer PRIMARY KEY);"
CREATE_BETA = "CREATE TABLE beta (id integer PRIMARY KEY);\nINSERT INTO beta VALUES (1);"
BROKEN_SQL = "CREATE TABLE gamma (id integer PRIMARY KEY); SELECT * FROM missing_table;"


def _write(directory: Path, files: dict[str, str]) -> Path:
    """Write migration files into ``directory`` and return it."""
    for filename, content in files.items():
        (directory / filename).write_text(content, encoding="utf-8")
    return directory


def _table_exists(settings: DatabaseSettings, table: str) -> bool:
    """Whether ``table`` exists in the database."""
    with psycopg.connect(**settings.connection_kwargs()) as connection:
        row = connection.execute("SELECT to_regclass(%s) IS NOT NULL", (table,)).fetchone()
    return row is not None and bool(row[0])


# ##################################################################################################
# ######################################     DISCOVERY     #########################################
# ##################################################################################################


def test_migrations_are_read_in_version_order(tmp_path: Path) -> None:
    _write(tmp_path, {"0002_beta.sql": CREATE_BETA, "0001_alpha.sql": CREATE_ALPHA, ".gitkeep": ""})
    migrations = discover_migrations(tmp_path)
    assert [(migration.version, migration.name) for migration in migrations] == [(1, "alpha"), (2, "beta")]
    assert migrations[0].sql == CREATE_ALPHA


def test_checksum_changes_when_the_file_changes(tmp_path: Path) -> None:
    _write(tmp_path, {"0001_alpha.sql": CREATE_ALPHA})
    before = discover_migrations(tmp_path)[0].checksum
    _write(tmp_path, {"0001_alpha.sql": CREATE_ALPHA + "\n-- edited"})
    assert discover_migrations(tmp_path)[0].checksum != before


def test_sql_is_not_part_of_the_repr(tmp_path: Path) -> None:
    _write(tmp_path, {"0001_alpha.sql": CREATE_ALPHA})
    assert "CREATE TABLE" not in repr(discover_migrations(tmp_path)[0])


@pytest.mark.parametrize("filename", ["1_alpha.sql", "0001-alpha.sql", "0001_Alpha.sql", "alpha.sql"])
def test_a_badly_named_sql_file_is_refused(tmp_path: Path, filename: str) -> None:
    _write(tmp_path, {filename: CREATE_ALPHA})
    with pytest.raises(MigrationError, match="must be named"):
        discover_migrations(tmp_path)


def test_a_duplicated_version_is_refused(tmp_path: Path) -> None:
    _write(tmp_path, {"0001_alpha.sql": CREATE_ALPHA, "0001_beta.sql": CREATE_BETA})
    with pytest.raises(MigrationError, match="two migration files have version 0001"):
        discover_migrations(tmp_path)


def test_a_gap_in_the_versions_is_refused(tmp_path: Path) -> None:
    _write(tmp_path, {"0001_alpha.sql": CREATE_ALPHA, "0003_beta.sql": CREATE_BETA})
    with pytest.raises(MigrationError, match="migration 0002 is missing"):
        discover_migrations(tmp_path)


def test_versions_start_at_one(tmp_path: Path) -> None:
    _write(tmp_path, {"0002_beta.sql": CREATE_BETA})
    with pytest.raises(MigrationError, match="migration 0001 is missing"):
        discover_migrations(tmp_path)


def test_an_empty_directory_has_no_migrations(tmp_path: Path) -> None:
    assert discover_migrations(tmp_path) == []


def test_a_missing_directory_is_refused(tmp_path: Path) -> None:
    with pytest.raises(MigrationError, match="does not exist"):
        discover_migrations(tmp_path / "sql")


def test_the_packaged_migrations_start_with_the_streaming_schema() -> None:
    migrations = discover_migrations(SQL_DIRECTORY)
    assert (migrations[0].version, migrations[0].name) == (1, "streaming_schema")


# ##################################################################################################
# ################################     MIGRATOR (INTEGRATION)     ##################################
# ##################################################################################################


def test_status_lists_everything_as_pending_and_changes_nothing(
    tmp_path: Path, empty_database: DatabaseSettings
) -> None:
    migrations = discover_migrations(_write(tmp_path, {"0001_alpha.sql": CREATE_ALPHA}))
    statuses = Migrator(empty_database, migrations).status()
    assert [(status.version, status.state, status.applied_at) for status in statuses] == [
        (1, MigrationState.PENDING, None)
    ]
    assert not _table_exists(empty_database, "schema_migrations")


def test_pending_migrations_are_applied_in_order_and_recorded(tmp_path: Path, empty_database: DatabaseSettings) -> None:
    migrations = discover_migrations(_write(tmp_path, {"0001_alpha.sql": CREATE_ALPHA, "0002_beta.sql": CREATE_BETA}))
    migrator = Migrator(empty_database, migrations)
    applied = migrator.apply_pending()
    assert [migration.version for migration in applied] == [1, 2]
    assert _table_exists(empty_database, "alpha")
    assert _table_exists(empty_database, "beta")
    statuses = migrator.status()
    assert all(status.state is MigrationState.APPLIED for status in statuses)
    assert all(status.applied_at is not None for status in statuses)


def test_a_second_run_applies_nothing(tmp_path: Path, empty_database: DatabaseSettings) -> None:
    migrations = discover_migrations(_write(tmp_path, {"0001_alpha.sql": CREATE_ALPHA}))
    Migrator(empty_database, migrations).apply_pending()
    assert Migrator(empty_database, migrations).apply_pending() == []


def test_only_new_migrations_are_applied(tmp_path: Path, empty_database: DatabaseSettings) -> None:
    _write(tmp_path, {"0001_alpha.sql": CREATE_ALPHA})
    Migrator(empty_database, discover_migrations(tmp_path)).apply_pending()
    _write(tmp_path, {"0002_beta.sql": CREATE_BETA})
    applied = Migrator(empty_database, discover_migrations(tmp_path)).apply_pending()
    assert [migration.version for migration in applied] == [2]


def test_a_failed_migration_leaves_no_trace_and_keeps_the_earlier_ones(
    tmp_path: Path, empty_database: DatabaseSettings
) -> None:
    migrations = discover_migrations(_write(tmp_path, {"0001_alpha.sql": CREATE_ALPHA, "0002_gamma.sql": BROKEN_SQL}))
    migrator = Migrator(empty_database, migrations)
    with pytest.raises(MigrationError, match="migration 0002_gamma failed") as excinfo:
        migrator.apply_pending()
    assert isinstance(excinfo.value.__cause__, psycopg.Error)
    assert _table_exists(empty_database, "alpha")
    assert not _table_exists(empty_database, "gamma")
    states = [status.state for status in migrator.status()]
    assert states == [MigrationState.APPLIED, MigrationState.PENDING]


def test_an_edited_applied_migration_is_refused(tmp_path: Path, empty_database: DatabaseSettings) -> None:
    _write(tmp_path, {"0001_alpha.sql": CREATE_ALPHA})
    Migrator(empty_database, discover_migrations(tmp_path)).apply_pending()
    _write(tmp_path, {"0001_alpha.sql": CREATE_ALPHA + "\n-- edited"})
    migrator = Migrator(empty_database, discover_migrations(tmp_path))
    with pytest.raises(MigrationError, match="changed after it was applied"):
        migrator.apply_pending()
    with pytest.raises(MigrationError, match="changed after it was applied"):
        migrator.status()


def test_a_database_newer_than_the_files_is_refused(tmp_path: Path, empty_database: DatabaseSettings) -> None:
    _write(tmp_path, {"0001_alpha.sql": CREATE_ALPHA, "0002_beta.sql": CREATE_BETA})
    Migrator(empty_database, discover_migrations(tmp_path)).apply_pending()
    (tmp_path / "0002_beta.sql").unlink()
    with pytest.raises(MigrationError, match="no file describes it"):
        Migrator(empty_database, discover_migrations(tmp_path)).apply_pending()
