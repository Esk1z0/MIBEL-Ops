"""Read-only login roles of the manager database.

Migration 0001 creates the group role ``mibel_readonly`` (no login, ``SELECT`` only). The login roles that
join it need a password, and passwords never go into SQL files (AGENTS.md §3), so this module creates or
updates them from the environment after the migrations: ``guest`` now, ``grafana`` in M4.

References: A-31 in docs/06_technical_decisions.md · docs/03_diagrams.md §4.2.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass

import psycopg
from psycopg import sql

from mibel_manager.settings import DatabaseSettings, read_secret


# ##################################################################################################
# #######################################     CONSTANTS     ########################################
# ##################################################################################################


READONLY_GROUP = "mibel_readonly"


# ##################################################################################################
# #########################################     TYPES     ##########################################
# ##################################################################################################


@dataclass(frozen=True)
class LoginRole:
    """A read-only login role and the environment variable that holds its password."""

    name: str
    password_variable: str


READONLY_LOGIN_ROLES = (LoginRole("guest", "GUEST_DB_PASSWORD"),)


# ##################################################################################################
# #######################################     PUBLIC API     #######################################
# ##################################################################################################


def ensure_readonly_roles(
    settings: DatabaseSettings,
    environ: Mapping[str, str],
    roles: Sequence[LoginRole] = READONLY_LOGIN_ROLES,
) -> list[str]:
    """Create or update every read-only login role and make it a member of ``mibel_readonly``.

    Idempotent: an existing role gets the password of the environment again (so changing ``.env`` and
    running ``migrate`` rotates it) and loses any power it should not have (superuser, create databases or
    roles, replication). All passwords are read before touching the database, so a missing one changes
    nothing.

    Returns:
        The names of the roles ensured, in order.

    Raises:
        ConfigError: a password variable is missing, empty or a placeholder.
        psycopg.Error: the database refused a statement (e.g. migration 0001 not applied, so the group
            role does not exist). The error never includes the password.
    """
    passwords = [read_secret(environ, role.password_variable) for role in roles]
    with psycopg.connect(**settings.connection_kwargs(), autocommit=True) as connection, connection.transaction():
        for role, password in zip(roles, passwords, strict=True):
            _ensure_role(connection, role.name, password)
    return [role.name for role in roles]


# ##################################################################################################
# ####################################     PRIVATE HELPERS     #####################################
# ##################################################################################################


def _ensure_role(connection: psycopg.Connection[tuple[object, ...]], name: str, password: str) -> None:
    """Create the role if missing, then set its login, password, limits and group membership."""
    role = sql.Identifier(name)
    exists = connection.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (name,)).fetchone()
    if exists is None:
        connection.execute(sql.SQL("CREATE ROLE {}").format(role))
    # role statements take no bind parameters, so the password is quoted client-side as a literal; the
    # Compose server does not log statements (log_statement = none), so it is not written anywhere
    connection.execute(
        sql.SQL(
            "ALTER ROLE {} WITH LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD {}"
        ).format(role, sql.Literal(password))
    )
    connection.execute(sql.SQL("GRANT {} TO {}").format(sql.Identifier(READONLY_GROUP), role))
