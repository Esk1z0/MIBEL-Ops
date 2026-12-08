"""Read-only login roles: created from the environment, members of mibel_readonly, unable to write."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import replace

import psycopg
import pytest
from psycopg import sql

from mibel_manager.settings import ConfigError, DatabaseSettings
from mibel_manager.storage.migrations import Migrator, discover_migrations
from mibel_manager.storage.roles import LoginRole, ensure_readonly_roles


FIRST_PASSWORD = "FAKE-PASSWORD-ONE"
SECOND_PASSWORD = "FAKE-PASSWORD-TWO"


@pytest.fixture
def migrated_database(empty_database: DatabaseSettings) -> DatabaseSettings:
    """Return a throwaway database with every packaged migration applied."""
    Migrator(empty_database, discover_migrations()).apply_pending()
    return empty_database


def _as_role(settings: DatabaseSettings, role: LoginRole, password: str) -> DatabaseSettings:
    """Return the same database reached as ``role``."""
    return replace(settings, user=role.name, password=password)


# ##################################################################################################
# ######################################     CREATION     ##########################################
# ##################################################################################################


def test_a_login_role_can_read_but_not_write(
    migrated_database: DatabaseSettings, make_login_role: Callable[[], LoginRole]
) -> None:
    role = make_login_role()
    ensure_readonly_roles(migrated_database, {role.password_variable: FIRST_PASSWORD}, [role])
    with psycopg.connect(**_as_role(migrated_database, role, FIRST_PASSWORD).connection_kwargs()) as connection:
        assert connection.execute("SELECT count(*) FROM observations").fetchone() == (0,)
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            connection.execute("DELETE FROM ingest_batches")


def test_running_again_rotates_the_password(
    migrated_database: DatabaseSettings, make_login_role: Callable[[], LoginRole]
) -> None:
    role = make_login_role()
    ensure_readonly_roles(migrated_database, {role.password_variable: FIRST_PASSWORD}, [role])
    names = ensure_readonly_roles(migrated_database, {role.password_variable: SECOND_PASSWORD}, [role])
    assert names == [role.name]
    psycopg.connect(**_as_role(migrated_database, role, SECOND_PASSWORD).connection_kwargs()).close()
    with pytest.raises(psycopg.OperationalError):
        psycopg.connect(**_as_role(migrated_database, role, FIRST_PASSWORD).connection_kwargs())


def test_an_existing_role_loses_extra_powers(
    migrated_database: DatabaseSettings, make_login_role: Callable[[], LoginRole]
) -> None:
    role = make_login_role()
    with psycopg.connect(**migrated_database.connection_kwargs(), autocommit=True) as connection:
        connection.execute(sql.SQL("CREATE ROLE {} CREATEDB CREATEROLE").format(sql.Identifier(role.name)))
    ensure_readonly_roles(migrated_database, {role.password_variable: FIRST_PASSWORD}, [role])
    with psycopg.connect(**migrated_database.connection_kwargs()) as connection:
        row = connection.execute(
            "SELECT rolcanlogin, rolsuper, rolcreatedb, rolcreaterole FROM pg_roles WHERE rolname = %s",
            (role.name,),
        ).fetchone()
    assert row == (True, False, False, False)


# ##################################################################################################
# ######################################     FAILURES     ##########################################
# ##################################################################################################


def test_a_missing_password_changes_nothing(
    migrated_database: DatabaseSettings, make_login_role: Callable[[], LoginRole]
) -> None:
    first = make_login_role()
    second = make_login_role()
    with pytest.raises(ConfigError, match=second.password_variable):
        ensure_readonly_roles(migrated_database, {first.password_variable: FIRST_PASSWORD}, [first, second])
    with psycopg.connect(**migrated_database.connection_kwargs()) as connection:
        row = connection.execute("SELECT count(*) FROM pg_roles WHERE rolname = %s", (first.name,)).fetchone()
    assert row == (0,)
