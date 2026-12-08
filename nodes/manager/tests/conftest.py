"""Shared fixtures: a temporary database in the Compose TimescaleDB for the integration tests.

The tests connect as the owner role of ``nodes/manager/deploy/.env`` (or the ``POSTGRES_*`` variables of the
environment), create one ``mibel_test_<random>`` per test, and drop it when the test ends (A-31). Without credentials
or without a reachable database the integration tests are skipped, never run against ``mibel``.
"""

from __future__ import annotations

import secrets
from collections.abc import Callable, Iterator
from dataclasses import replace
from pathlib import Path

import psycopg
import pytest
from psycopg import sql

from mibel_manager.settings import ConfigError, DatabaseSettings, load_database_settings, merge_environment
from mibel_manager.storage.roles import LoginRole


# ##################################################################################################
# #######################################     CONSTANTS     ########################################
# ##################################################################################################


ENV_FILE = Path(__file__).resolve().parents[1] / "deploy" / ".env"
TEST_DATABASE_PREFIX = "mibel_test_"
TEST_ROLE_PREFIX = "mibel_test_role_"
CONNECT_TIMEOUT_SECONDS = 3


# ##################################################################################################
# #######################################     FIXTURES     #########################################
# ##################################################################################################


@pytest.fixture(scope="session")
def admin_settings() -> DatabaseSettings:
    """Return the owner-role settings of the Compose database; skip when it is not available."""
    return _admin_settings()


@pytest.fixture
def make_database(admin_settings: DatabaseSettings) -> Iterator[Callable[[], DatabaseSettings]]:
    """Return a factory of empty throwaway databases; every one is dropped when the test ends.

    One database per test instead of emptying a shared one: dropping the ``public`` schema removes the
    TimescaleDB extension while its background worker may be reading the catalog, which deadlocks.
    ``DROP DATABASE … WITH (FORCE)`` stops that worker first.
    """
    created: list[str] = []

    def create() -> DatabaseSettings:
        name = TEST_DATABASE_PREFIX + secrets.token_hex(4)
        _run_as_admin(admin_settings, sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
        created.append(name)
        return replace(admin_settings, database=name)

    try:
        yield create
    finally:
        for name in created:
            drop = sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(sql.Identifier(name))
            _run_as_admin(admin_settings, drop)


@pytest.fixture
def empty_database(make_database: Callable[[], DatabaseSettings]) -> DatabaseSettings:
    """Return one empty throwaway database for the test."""
    return make_database()


@pytest.fixture
def make_login_role(admin_settings: DatabaseSettings) -> Iterator[Callable[[], LoginRole]]:
    """Return a factory of throwaway read-only login roles; every one is dropped when the test ends.

    Roles belong to the whole server, so the tests never touch ``guest`` or ``grafana``: they would change
    the password of the real roles.
    """
    created: list[str] = []

    def create() -> LoginRole:
        name = TEST_ROLE_PREFIX + secrets.token_hex(4)
        created.append(name)
        return LoginRole(name, name.upper() + "_PASSWORD")

    try:
        yield create
    finally:
        for name in created:
            _run_as_admin(admin_settings, sql.SQL("DROP ROLE IF EXISTS {}").format(sql.Identifier(name)))


# ##################################################################################################
# ####################################     PRIVATE HELPERS     #####################################
# ##################################################################################################


def _admin_settings() -> DatabaseSettings:
    """Return the owner-role settings, or skip the test when there are none or the database is down."""
    env_file = ENV_FILE if ENV_FILE.is_file() else None
    try:
        settings = load_database_settings(merge_environment(env_file))
    except ConfigError as exc:
        pytest.skip(f"no database credentials for the integration tests: {exc}")
    try:
        psycopg.connect(**settings.connection_kwargs(), connect_timeout=CONNECT_TIMEOUT_SECONDS).close()
    except psycopg.OperationalError:
        pytest.skip(f"database {settings.describe()} is not reachable; start the Compose services")
    return settings


def _run_as_admin(admin: DatabaseSettings, statement: sql.Composed) -> None:
    """Run one statement as the owner role, outside a transaction (``CREATE/DROP DATABASE``, ``DROP ROLE``)."""
    with psycopg.connect(**admin.connection_kwargs(), autocommit=True) as connection:
        connection.execute(statement)
