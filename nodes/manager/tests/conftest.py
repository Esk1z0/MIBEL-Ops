"""Shared fixtures: a temporary database in the Compose TimescaleDB for the integration tests.

The tests connect as the owner role of ``nodes/manager/deploy/.env`` (or the ``POSTGRES_*`` variables of the
environment), create one ``mibel_test_<random>`` per test, and drop it when the test ends (A-31). Without credentials
or without a reachable database the integration tests are skipped, never run against ``mibel``.
"""

from __future__ import annotations

import os
import secrets
from collections.abc import Callable, Iterator
from dataclasses import replace
from pathlib import Path

import psycopg
import pytest
from psycopg import sql

from mibel_manager.settings import ConfigError, DatabaseSettings, load_database_settings


# ##################################################################################################
# #######################################     CONSTANTS     ########################################
# ##################################################################################################


ENV_FILE = Path(__file__).resolve().parents[1] / "deploy" / ".env"
TEST_DATABASE_PREFIX = "mibel_test_"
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


# ##################################################################################################
# ####################################     PRIVATE HELPERS     #####################################
# ##################################################################################################


def _admin_settings() -> DatabaseSettings:
    """Return the owner-role settings, or skip the test when there are none or the database is down."""
    environ = {**_read_env_file(ENV_FILE), **os.environ}
    try:
        settings = load_database_settings(environ)
    except ConfigError as exc:
        pytest.skip(f"no database credentials for the integration tests: {exc}")
    try:
        psycopg.connect(**settings.connection_kwargs(), connect_timeout=CONNECT_TIMEOUT_SECONDS).close()
    except psycopg.OperationalError:
        pytest.skip(f"database {settings.describe()} is not reachable; start the Compose services")
    return settings


def _run_as_admin(admin: DatabaseSettings, statement: sql.Composed) -> None:
    """Run one statement that cannot run inside a transaction (``CREATE/DROP DATABASE``)."""
    with psycopg.connect(**admin.connection_kwargs(), autocommit=True) as connection:
        connection.execute(statement)


def _read_env_file(path: Path) -> dict[str, str]:
    """Read ``KEY=VALUE`` lines of a Compose ``.env``; missing file → empty."""
    if not path.is_file():
        return {}
    variables: dict[str, str] = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#") or "=" not in stripped:
            continue
        key, _, value = stripped.partition("=")
        variables[key.strip()] = value.strip().strip("\"'")
    return variables
