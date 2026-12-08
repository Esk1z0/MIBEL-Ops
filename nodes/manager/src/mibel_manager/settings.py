"""Settings of the manager, read from the environment.

The variable names are the ones of the Docker Compose ``.env`` (``nodes/manager/deploy/.env.example``), so
the same file serves the containers and a process started by hand on the host. Passwords are never part of
``repr`` or of any text meant for logs (AGENTS.md §3).

References: A-29, A-31 in docs/06_technical_decisions.md · docs/03_diagrams.md §4.2.
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import TypedDict


# ##################################################################################################
# #######################################     CONSTANTS     ########################################
# ##################################################################################################


HOST_VARIABLE = "POSTGRES_HOST"
PORT_VARIABLE = "POSTGRES_PORT"
DATABASE_VARIABLE = "POSTGRES_DB"
USER_VARIABLE = "POSTGRES_USER"
PASSWORD_VARIABLE = "POSTGRES_PASSWORD"

# defaults for a process on the host talking to the Compose database (ports bound to 127.0.0.1)
DEFAULT_HOST = "localhost"
DEFAULT_PORT = 5432
DEFAULT_DATABASE = "mibel"
DEFAULT_USER = "mibel"

# .env.example values look like <choose-a-password>; one left unchanged is not a real secret
PLACEHOLDER_START = "<"
PLACEHOLDER_END = ">"
MAX_PORT = 65535


# ##################################################################################################
# #########################################     TYPES     ##########################################
# ##################################################################################################


class ConnectionKwargs(TypedDict):
    """Keyword arguments of ``psycopg.connect``; typed so mypy checks them against its signature."""

    host: str
    port: int
    dbname: str
    user: str
    password: str


class ConfigError(Exception):
    """The environment does not describe a usable configuration."""


@dataclass(frozen=True)
class DatabaseSettings:
    """Where and as whom the manager connects to TimescaleDB."""

    host: str
    port: int
    database: str
    user: str
    password: str = field(repr=False)

    def connection_kwargs(self) -> ConnectionKwargs:
        """Return the keyword arguments for ``psycopg.connect``.

        Separate arguments instead of a URL, so the password never ends up in a string that could be
        logged or shown in an error message.
        """
        return {
            "host": self.host,
            "port": self.port,
            "dbname": self.database,
            "user": self.user,
            "password": self.password,
        }

    def describe(self) -> str:
        """Return ``user@host:port/database``, safe for logs (no password)."""
        return f"{self.user}@{self.host}:{self.port}/{self.database}"


# ##################################################################################################
# #######################################     PUBLIC API     #######################################
# ##################################################################################################


def load_database_settings(environ: Mapping[str, str] | None = None) -> DatabaseSettings:
    """Build the database settings from the environment.

    Args:
        environ: variables to read; defaults to ``os.environ`` (tests pass a plain dict).

    Raises:
        ConfigError: the password is missing or still a placeholder, or the port is not a valid number.
    """
    variables = os.environ if environ is None else environ
    return DatabaseSettings(
        host=variables.get(HOST_VARIABLE) or DEFAULT_HOST,
        port=_parse_port(variables.get(PORT_VARIABLE)),
        database=variables.get(DATABASE_VARIABLE) or DEFAULT_DATABASE,
        user=variables.get(USER_VARIABLE) or DEFAULT_USER,
        password=read_secret(variables, PASSWORD_VARIABLE),
    )


def read_env_file(path: Path) -> dict[str, str]:
    """Read the ``KEY=VALUE`` lines of a Docker Compose ``.env`` file.

    Blank lines and ``#`` comments are skipped and surrounding quotes are removed. No variable expansion:
    the manager's ``.env`` only holds plain values.

    Raises:
        ConfigError: the file does not exist.
    """
    if not path.is_file():
        raise ConfigError(f"environment file {path} does not exist")
    variables: dict[str, str] = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#") or "=" not in stripped:
            continue
        key, _, value = stripped.partition("=")
        variables[key.strip()] = value.strip().strip("\"'")
    return variables


def merge_environment(env_file: Path | None, environ: Mapping[str, str] | None = None) -> dict[str, str]:
    """Return the variables of ``env_file`` overridden by the process environment, as Compose does."""
    process = os.environ if environ is None else environ
    from_file = read_env_file(env_file) if env_file is not None else {}
    return {**from_file, **process}


def read_secret(variables: Mapping[str, str], name: str) -> str:
    """Return a required secret, refusing an empty value or an unchanged ``.env.example`` placeholder.

    Raises:
        ConfigError: the variable is missing, empty or a placeholder. The message names the variable,
            never its value.
    """
    value = variables.get(name, "").strip()
    if not value:
        raise ConfigError(f"environment variable {name} is not set")
    if _is_placeholder(value):
        raise ConfigError(f"environment variable {name} still holds the .env.example placeholder")
    return value


# ##################################################################################################
# ####################################     PRIVATE HELPERS     #####################################
# ##################################################################################################


def _parse_port(text: str | None) -> int:
    """Return the TCP port, or the default when the variable is unset or empty."""
    if not text:
        return DEFAULT_PORT
    try:
        port = int(text)
    except ValueError:
        raise ConfigError(f"{PORT_VARIABLE} must be a number, got {text!r}") from None
    if not 1 <= port <= MAX_PORT:
        raise ConfigError(f"{PORT_VARIABLE} must be between 1 and {MAX_PORT}, got {port}")
    return port


def _is_placeholder(value: str) -> bool:
    """Whether a value is an ``.env.example`` placeholder such as ``<choose-a-password>``."""
    return value.startswith(PLACEHOLDER_START) and value.endswith(PLACEHOLDER_END)
