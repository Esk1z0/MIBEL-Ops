"""Shared fixtures: a temporary database in the Compose TimescaleDB for the integration tests.

The tests connect as the owner role of ``nodes/manager/deploy/.env`` (or the ``POSTGRES_*`` variables of the
environment), create one ``mibel_test_<random>`` per test, and drop it when the test ends (A-31). Without credentials
or without a reachable database the integration tests are skipped, never run against ``mibel``.
"""

from __future__ import annotations

import secrets
from collections.abc import Callable, Iterator
from dataclasses import dataclass, replace
from pathlib import Path

import psycopg
import pytest
from confluent_kafka import KafkaException
from confluent_kafka.admin import AdminClient
from psycopg import sql

from mibel_manager.settings import ConfigError, DatabaseSettings, load_database_settings, merge_environment
from mibel_manager.storage.migrations import Migrator, discover_migrations
from mibel_manager.storage.roles import LoginRole


# ##################################################################################################
# #######################################     CONSTANTS     ########################################
# ##################################################################################################


ENV_FILE = Path(__file__).resolve().parents[1] / "deploy" / ".env"
TEST_DATABASE_PREFIX = "mibel_test_"
TEST_ROLE_PREFIX = "mibel_test_role_"
# throwaway topics: mibel_test.<random>.raw.<source>; only names with this prefix are ever deleted
TEST_TOPIC_PREFIX = "mibel_test."
KAFKA_BOOTSTRAP = "localhost:9092"
KAFKA_TIMEOUT_SECONDS = 10.0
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
def migrated_database(empty_database: DatabaseSettings) -> DatabaseSettings:
    """Return a throwaway database with every packaged migration applied."""
    Migrator(empty_database, discover_migrations()).apply_pending()
    return empty_database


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


@dataclass(frozen=True)
class KafkaNamespace:
    """A throwaway topic namespace: topics ``<prefix>.raw.<source>`` and the pattern that matches them."""

    prefix: str
    bootstrap_servers: str

    def raw_topic(self, source: str) -> str:
        """Return the raw-data topic of ``source`` in this namespace."""
        return f"{self.prefix}.raw.{source}"

    @property
    def pattern(self) -> str:
        """Return the subscription pattern of the raw topics of this namespace."""
        return "^" + self.prefix.replace(".", "\\.") + "\\.raw\\..*"


@pytest.fixture
def kafka_namespace() -> Iterator[KafkaNamespace]:
    """Return a throwaway topic namespace on the Compose Kafka; its topics are deleted when the test ends.

    Skipped when Kafka is not reachable. Only topics whose name starts with ``mibel_test.`` are deleted.
    """
    admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP})
    try:
        admin.list_topics(timeout=3)
    except KafkaException:
        pytest.skip(f"Kafka at {KAFKA_BOOTSTRAP} is not reachable; start the Compose services")
    namespace = KafkaNamespace(TEST_TOPIC_PREFIX + secrets.token_hex(4), KAFKA_BOOTSTRAP)
    try:
        yield namespace
    finally:
        _delete_test_topics(admin, namespace.prefix)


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


def _delete_test_topics(admin: AdminClient, prefix: str) -> None:
    """Delete the topics of one test namespace (never a topic outside ``mibel_test.``)."""
    if not prefix.startswith(TEST_TOPIC_PREFIX):
        raise ValueError(f"refusing to delete topics outside {TEST_TOPIC_PREFIX}: {prefix}")
    topics = [name for name in admin.list_topics(timeout=KAFKA_TIMEOUT_SECONDS).topics if name.startswith(prefix)]
    if not topics:
        return
    for future in admin.delete_topics(topics, operation_timeout=KAFKA_TIMEOUT_SECONDS).values():
        future.result()
