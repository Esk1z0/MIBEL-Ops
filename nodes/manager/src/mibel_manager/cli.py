"""Command line of the manager: ``mibel-manager migrate [--status] [--env-file PATH]`` and ``consume``.

``migrate`` applies the pending SQL migrations and then ensures the read-only login roles; ``--status``
only reports which migrations are applied or pending. ``consume`` runs the same migrate step, starts the
``/metrics`` endpoint and the Kafka consumer loop until SIGTERM or SIGINT; it is the container's command
(docs/03_diagrams.md §4.2, run-time flows).

Exit codes: 0 success or clean stop, 1 a step failed (the message names it, never a password).

References: A-31 in docs/06_technical_decisions.md.
"""

from __future__ import annotations

import argparse
import logging
import signal
import sys
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path

import psycopg
from confluent_kafka import Consumer, KafkaException

from mibel_manager import __version__
from mibel_manager.consumer.metrics import ConsumerMetrics, start_metrics_server
from mibel_manager.consumer.runner import ConsumerRunner
from mibel_manager.logs import configure_logging
from mibel_manager.settings import (
    ConfigError,
    DatabaseSettings,
    load_database_settings,
    load_kafka_settings,
    load_metrics_settings,
    merge_environment,
)
from mibel_manager.storage.migrations import MigrationError, MigrationStatus, Migrator, discover_migrations
from mibel_manager.storage.roles import ensure_readonly_roles


# ##################################################################################################
# #######################################     CONSTANTS     ########################################
# ##################################################################################################


EXIT_OK = 0
EXIT_FAILED = 1
PROGRAM = "mibel-manager"
COMMAND_MIGRATE = "migrate"
COMMAND_CONSUME = "consume"
STOP_SIGNALS = (signal.SIGTERM, signal.SIGINT)

LOGGER = logging.getLogger("mibel_manager.cli")


# ##################################################################################################
# #######################################     PUBLIC API     #######################################
# ##################################################################################################


def main(argv: Sequence[str] | None = None, environ: Mapping[str, str] | None = None) -> int:
    """Run the command line and return its exit code.

    Args:
        argv: arguments without the program name; defaults to ``sys.argv[1:]``.
        environ: process environment; defaults to ``os.environ`` (tests pass a plain dict).
    """
    arguments = _build_parser().parse_args(argv)
    try:
        variables = merge_environment(arguments.env_file, environ)
        if arguments.command == COMMAND_CONSUME:
            _consume(variables)
        elif arguments.status:
            _print_status(variables)
        else:
            _migrate(variables)
    except KafkaException as exc:
        print(f"{PROGRAM}: kafka error: {exc}", file=sys.stderr)
        return EXIT_FAILED
    except (ConfigError, MigrationError) as exc:
        print(f"{PROGRAM}: {exc}", file=sys.stderr)
        return EXIT_FAILED
    except psycopg.Error as exc:
        print(f"{PROGRAM}: database error: {exc}", file=sys.stderr)
        return EXIT_FAILED
    return EXIT_OK


# ##################################################################################################
# ####################################     PRIVATE HELPERS     #####################################
# ##################################################################################################


def _build_parser() -> argparse.ArgumentParser:
    """Describe the commands and options."""
    parser = argparse.ArgumentParser(prog=PROGRAM, description="MIBEL-Ops manager node.")
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    commands = parser.add_subparsers(dest="command", required=True)
    migrate = commands.add_parser(COMMAND_MIGRATE, help="apply pending DB migrations, then ensure read-only roles")
    migrate.add_argument("--status", action="store_true", help="only list applied and pending migrations")
    _add_env_file_option(migrate)
    consume = commands.add_parser(COMMAND_CONSUME, help="migrate, then store the Kafka messages until stopped")
    _add_env_file_option(consume)
    return parser


def _add_env_file_option(parser: argparse.ArgumentParser) -> None:
    """Add ``--env-file`` to a command."""
    parser.add_argument(
        "--env-file",
        type=Path,
        default=None,
        help="Compose .env to read (the process environment wins over it)",
    )


def _migrate(variables: Mapping[str, str], report: Callable[[str], None] = print) -> None:
    """Apply the pending migrations, then create or update the read-only login roles.

    Args:
        report: where each progress line goes: plain ``print`` by hand, the JSON logger in ``consume``.
    """
    settings = load_database_settings(variables)
    report(f"migrating {settings.describe()}")
    applied = Migrator(settings, discover_migrations()).apply_pending()
    if not applied:
        report("database is up to date")
    for migration in applied:
        report(f"applied {migration.version:04d}_{migration.name}")
    for role in ensure_readonly_roles(settings, variables):
        report(f"read-only role ready: {role}")


def _consume(variables: Mapping[str, str]) -> None:
    """Migrate, serve ``/metrics`` and run the consumer loop until SIGTERM or SIGINT."""
    configure_logging()
    kafka_settings = load_kafka_settings(variables)
    metrics_settings = load_metrics_settings(variables)
    _migrate(variables, LOGGER.info)
    database_settings = load_database_settings(variables)
    metrics = ConsumerMetrics()
    start_metrics_server(metrics_settings, metrics)
    runner = ConsumerRunner(
        consumer=Consumer(kafka_settings.consumer_config()),
        connect=_connection_factory(database_settings),
        subscription=kafka_settings.subscription(),
        metrics=metrics,
    )
    for stop_signal in STOP_SIGNALS:
        signal.signal(stop_signal, lambda _signal, _frame: runner.stop())
    runner.run()


def _connection_factory(settings: DatabaseSettings) -> Callable[[], psycopg.Connection[tuple[object, ...]]]:
    """Return a function that opens a new autocommit connection (the runner reconnects after a failure)."""

    def connect() -> psycopg.Connection[tuple[object, ...]]:
        return psycopg.connect(**settings.connection_kwargs(), autocommit=True)

    return connect


def _print_status(variables: Mapping[str, str]) -> None:
    """Print one line per migration: version, name, state and when it was applied."""
    settings = load_database_settings(variables)
    print(f"migrations of {settings.describe()}")
    for status in Migrator(settings, discover_migrations()).status():
        print(_format_status(status))


def _format_status(status: MigrationStatus) -> str:
    """Return ``0001_name  applied  2026-12-08 10:00:00+00:00`` or ``0002_name  pending``."""
    line = f"{status.version:04d}_{status.name}  {status.state.value}"
    if status.applied_at is None:
        return line
    return f"{line}  {status.applied_at.isoformat(sep=' ', timespec='seconds')}"
