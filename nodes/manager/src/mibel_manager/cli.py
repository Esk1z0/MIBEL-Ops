"""Command line of the manager: ``mibel-manager migrate [--status] [--env-file PATH]``.

``migrate`` applies the pending SQL migrations and then ensures the read-only login roles; ``--status``
only reports which migrations are applied or pending. Run by hand in M2, and on container start from M3
(docs/03_diagrams.md §4.2, run-time flow).

Exit codes: 0 success, 1 a step failed (the message names it, never a password).

References: A-31 in docs/06_technical_decisions.md.
"""

from __future__ import annotations

import argparse
import sys
from collections.abc import Mapping, Sequence
from pathlib import Path

import psycopg

from mibel_manager import __version__
from mibel_manager.settings import ConfigError, load_database_settings, merge_environment
from mibel_manager.storage.migrations import MigrationError, MigrationStatus, Migrator, discover_migrations
from mibel_manager.storage.roles import ensure_readonly_roles


# ##################################################################################################
# #######################################     CONSTANTS     ########################################
# ##################################################################################################


EXIT_OK = 0
EXIT_FAILED = 1
PROGRAM = "mibel-manager"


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
        if arguments.status:
            _print_status(variables)
        else:
            _migrate(variables)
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
    migrate = commands.add_parser("migrate", help="apply pending DB migrations, then ensure read-only roles")
    migrate.add_argument("--status", action="store_true", help="only list applied and pending migrations")
    migrate.add_argument(
        "--env-file",
        type=Path,
        default=None,
        help="Compose .env to read (the process environment wins over it)",
    )
    return parser


def _migrate(variables: Mapping[str, str]) -> None:
    """Apply the pending migrations, then create or update the read-only login roles."""
    settings = load_database_settings(variables)
    print(f"migrating {settings.describe()}")
    applied = Migrator(settings, discover_migrations()).apply_pending()
    if not applied:
        print("database is up to date")
    for migration in applied:
        print(f"applied {migration.version:04d}_{migration.name}")
    for role in ensure_readonly_roles(settings, variables):
        print(f"read-only role ready: {role}")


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
