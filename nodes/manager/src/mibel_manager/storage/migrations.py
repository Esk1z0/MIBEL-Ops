"""Forward-only SQL migrations of the manager database.

Each migration is a file ``NNNN_<name>.sql`` in ``storage/sql/``. Versions start at 1 and have no gaps, so
the order is the file order. An applied file must never change: its SHA-256 checksum is stored in
``schema_migrations`` and checked on every run.

    discover_migrations(dir) ──► [Migration 1, 2, …] ──► Migrator(settings, migrations)
                                                            ├─ status()        read only
                                                            └─ apply_pending() advisory lock,
                                                                               one transaction each

References: A-31 in docs/06_technical_decisions.md · docs/03_diagrams.md §4.2 (component and run-time flow).
"""

from __future__ import annotations

import hashlib
import re
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from pathlib import Path

import psycopg
from psycopg.rows import class_row

from mibel_manager.settings import DatabaseSettings


# ##################################################################################################
# #######################################     CONSTANTS     ########################################
# ##################################################################################################


SQL_DIRECTORY = Path(__file__).parent / "sql"
FILENAME_PATTERN = re.compile(r"^(?P<version>\d{4})_(?P<name>[a-z0-9_]+)\.sql$")
FIRST_VERSION = 1

# any fixed 64-bit number works; it only has to be the same for every migrator of this database
ADVISORY_LOCK_KEY = 0x6D6962656C6D6967  # "mibelmig" in ASCII

CREATE_HISTORY_TABLE = """
CREATE TABLE IF NOT EXISTS schema_migrations (
    version    integer     PRIMARY KEY,
    name       text        NOT NULL,
    checksum   text        NOT NULL,
    applied_at timestamptz NOT NULL DEFAULT now()
)
"""
SELECT_HISTORY = "SELECT version, name, checksum, applied_at FROM schema_migrations ORDER BY version"
INSERT_HISTORY = "INSERT INTO schema_migrations (version, name, checksum) VALUES (%s, %s, %s)"
HISTORY_TABLE_EXISTS = "SELECT to_regclass('schema_migrations') IS NOT NULL"


# ##################################################################################################
# #########################################     TYPES     ##########################################
# ##################################################################################################


class MigrationError(Exception):
    """The migration files or the migration history are not consistent, or a migration failed."""


class MigrationState(str, Enum):
    """Whether a migration is already in the database."""

    APPLIED = "applied"
    PENDING = "pending"


@dataclass(frozen=True)
class Migration:
    """One SQL migration file, read into memory."""

    version: int
    name: str
    checksum: str
    sql: str = field(repr=False)


@dataclass(frozen=True)
class MigrationStatus:
    """One line of ``mibel-manager migrate --status``."""

    version: int
    name: str
    state: MigrationState
    applied_at: datetime | None


@dataclass(frozen=True)
class _AppliedMigration:
    """One row of ``schema_migrations``."""

    version: int
    name: str
    checksum: str
    applied_at: datetime


# ##################################################################################################
# #######################################     PUBLIC API     #######################################
# ##################################################################################################


def discover_migrations(directory: Path = SQL_DIRECTORY) -> list[Migration]:
    """Read every ``NNNN_<name>.sql`` file of a directory, in version order.

    Other files (``.gitkeep``, notes) are ignored, but a ``.sql`` file with a wrong name is refused, so a
    migration is never skipped because of a typo. A missing directory is an error too: an install that left
    the SQL files out (package data) must not look like a database with nothing to migrate.

    Raises:
        MigrationError: the directory does not exist, a ``.sql`` file has a wrong name, two files share a
            version, or the versions do not run 1, 2, 3… without gaps.
    """
    if not directory.is_dir():
        raise MigrationError(f"migrations directory {directory} does not exist; is the package installed whole?")
    migrations = [_read_migration(path) for path in sorted(directory.glob("*.sql"))]
    migrations.sort(key=lambda migration: migration.version)
    _check_sequence(migrations)
    return migrations


class Migrator:
    """Apply the pending migrations to one database, or report which are pending."""

    def __init__(self, settings: DatabaseSettings, migrations: Sequence[Migration]) -> None:
        self._settings = settings
        self._migrations = list(migrations)

    def status(self) -> list[MigrationStatus]:
        """Return every known migration with its state, without changing the database.

        Raises:
            MigrationError: the history does not match the files (see ``apply_pending``).
        """
        with self._connect() as connection:
            applied = _read_history(connection)
        self._check_history(applied)
        return [self._status_of(migration, applied) for migration in self._migrations]

    def apply_pending(self) -> list[Migration]:
        """Apply the migrations that are not in ``schema_migrations`` yet, in order.

        An advisory lock keeps two migrators (two consumer containers starting at once) from racing. Each
        migration and its history row commit together, so a failed migration leaves no trace and the ones
        before it stay applied.

        Returns:
            The migrations applied by this call; empty when the database was up to date.

        Raises:
            MigrationError: an applied file changed, the database holds a version that no file describes,
                or a migration failed (the message names it; the database error is chained).
        """
        with self._connect() as connection, _advisory_lock(connection):
            connection.execute(CREATE_HISTORY_TABLE)
            applied = _read_history(connection)
            self._check_history(applied)
            pending = [migration for migration in self._migrations if migration.version not in applied]
            for migration in pending:
                _apply(connection, migration)
        return pending

    # --- helpers ---

    def _connect(self) -> psycopg.Connection[tuple[object, ...]]:
        """Open an autocommit connection, so every transaction block is a real transaction."""
        return psycopg.connect(**self._settings.connection_kwargs(), autocommit=True)

    def _check_history(self, applied: dict[int, _AppliedMigration]) -> None:
        """Refuse a history that the migration files do not explain."""
        known = {migration.version: migration for migration in self._migrations}
        for version, row in applied.items():
            migration = known.get(version)
            if migration is None:
                raise MigrationError(
                    f"database has migration {version:04d}_{row.name} but no file describes it "
                    "(is this code older than the database?)"
                )
            if migration.checksum != row.checksum:
                raise MigrationError(
                    f"migration {version:04d}_{migration.name} changed after it was applied; "
                    "add a new migration instead of editing an applied one"
                )

    @staticmethod
    def _status_of(migration: Migration, applied: dict[int, _AppliedMigration]) -> MigrationStatus:
        """Describe one migration as applied (with its date) or pending."""
        row = applied.get(migration.version)
        if row is None:
            return MigrationStatus(migration.version, migration.name, MigrationState.PENDING, None)
        return MigrationStatus(migration.version, migration.name, MigrationState.APPLIED, row.applied_at)


# ##################################################################################################
# ####################################     PRIVATE HELPERS     #####################################
# ##################################################################################################


def _read_migration(path: Path) -> Migration:
    """Read one migration file, refusing a name that does not follow ``NNNN_<name>.sql``."""
    match = FILENAME_PATTERN.match(path.name)
    if match is None:
        raise MigrationError(f"migration file {path.name} must be named NNNN_<lowercase_name>.sql")
    content = path.read_bytes()
    return Migration(
        version=int(match["version"]),
        name=match["name"],
        checksum=hashlib.sha256(content).hexdigest(),
        sql=content.decode("utf-8"),
    )


def _check_sequence(migrations: Sequence[Migration]) -> None:
    """Refuse duplicated versions and gaps; ``migrations`` is sorted by version."""
    expected = FIRST_VERSION
    for migration in migrations:
        if migration.version < expected:
            raise MigrationError(f"two migration files have version {migration.version:04d}")
        if migration.version > expected:
            raise MigrationError(f"migration {expected:04d} is missing before {migration.version:04d}_{migration.name}")
        expected += 1


def _read_history(connection: psycopg.Connection[tuple[object, ...]]) -> dict[int, _AppliedMigration]:
    """Return the applied migrations by version; empty when ``schema_migrations`` does not exist yet."""
    exists_row = connection.execute(HISTORY_TABLE_EXISTS).fetchone()
    if exists_row is None or not exists_row[0]:
        return {}
    history: dict[int, _AppliedMigration] = {}
    with connection.cursor(row_factory=class_row(_AppliedMigration)) as cursor:
        for row in cursor.execute(SELECT_HISTORY):
            history[row.version] = row
    return history


def _apply(connection: psycopg.Connection[tuple[object, ...]], migration: Migration) -> None:
    """Run one migration and record it in the same transaction."""
    try:
        with connection.transaction():
            # no parameters, so psycopg sends the whole file and it may hold several statements
            connection.execute(migration.sql.encode("utf-8"))
            connection.execute(INSERT_HISTORY, (migration.version, migration.name, migration.checksum))
    except psycopg.Error as exc:
        raise MigrationError(f"migration {migration.version:04d}_{migration.name} failed: {exc}") from exc


@contextmanager
def _advisory_lock(connection: psycopg.Connection[tuple[object, ...]]) -> Iterator[None]:
    """Hold the migrators' session lock; waits while another migrator holds it."""
    connection.execute("SELECT pg_advisory_lock(%s)", (ADVISORY_LOCK_KEY,))
    try:
        yield
    finally:
        connection.execute("SELECT pg_advisory_unlock(%s)", (ADVISORY_LOCK_KEY,))
