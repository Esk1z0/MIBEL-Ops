"""Command line: ``mibel-manager migrate`` and ``--status`` against a throwaway database."""

from __future__ import annotations

import json
import os
import signal
import socket
import threading
from collections.abc import Callable, Iterator, Mapping, Sequence
from pathlib import Path

import pytest

from conftest import KafkaNamespace
from mibel_manager import cli
from mibel_manager.settings import DatabaseSettings
from mibel_manager.storage import roles
from mibel_manager.storage.roles import LoginRole


FAKE_PASSWORD = "FAKE-PASSWORD-123"


def _environ(settings: DatabaseSettings) -> dict[str, str]:
    """Return the ``POSTGRES_*`` variables that point at ``settings``."""
    return {
        "POSTGRES_HOST": settings.host,
        "POSTGRES_PORT": str(settings.port),
        "POSTGRES_DB": settings.database,
        "POSTGRES_USER": settings.user,
        "POSTGRES_PASSWORD": settings.password,
    }


@pytest.fixture
def test_role(make_login_role: Callable[[], LoginRole], monkeypatch: pytest.MonkeyPatch) -> LoginRole:
    """Make ``migrate`` ensure a throwaway role instead of the real ``guest``."""
    role = make_login_role()

    def ensure_test_role(settings: DatabaseSettings, environ: Mapping[str, str]) -> list[str]:
        return roles.ensure_readonly_roles(settings, environ, [role])

    monkeypatch.setattr(cli, "ensure_readonly_roles", ensure_test_role)
    return role


def _run(argv: Sequence[str], environ: Mapping[str, str]) -> int:
    """Run the command line with ``environ`` as the whole process environment."""
    return cli.main(list(argv), environ)


# ##################################################################################################
# #######################################     MIGRATE     ##########################################
# ##################################################################################################


def test_migrate_applies_then_reports_up_to_date(
    empty_database: DatabaseSettings, test_role: LoginRole, capsys: pytest.CaptureFixture[str]
) -> None:
    environ = {**_environ(empty_database), test_role.password_variable: FAKE_PASSWORD}
    assert _run(["migrate"], environ) == cli.EXIT_OK
    first = capsys.readouterr().out
    assert "applied 0001_streaming_schema" in first
    assert f"read-only role ready: {test_role.name}" in first
    assert _run(["migrate"], environ) == cli.EXIT_OK
    assert "database is up to date" in capsys.readouterr().out


def test_status_lists_pending_then_applied(
    empty_database: DatabaseSettings, test_role: LoginRole, capsys: pytest.CaptureFixture[str]
) -> None:
    environ = {**_environ(empty_database), test_role.password_variable: FAKE_PASSWORD}
    assert _run(["migrate", "--status"], environ) == cli.EXIT_OK
    assert "0001_streaming_schema  pending" in capsys.readouterr().out
    _run(["migrate"], environ)
    capsys.readouterr()
    assert _run(["migrate", "--status"], environ) == cli.EXIT_OK
    assert "0001_streaming_schema  applied  " in capsys.readouterr().out


def test_env_file_is_read(
    empty_database: DatabaseSettings, test_role: LoginRole, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    env_file = tmp_path / ".env"
    lines = [f"{key}={value}" for key, value in _environ(empty_database).items()]
    env_file.write_text("\n".join(lines) + "\n", encoding="utf-8")
    assert _run(["migrate", "--status", "--env-file", str(env_file)], {}) == cli.EXIT_OK
    assert "pending" in capsys.readouterr().out


# ##################################################################################################
# #######################################     FAILURES     #########################################
# ##################################################################################################


def test_a_missing_role_password_fails_without_showing_secrets(
    empty_database: DatabaseSettings, test_role: LoginRole, capsys: pytest.CaptureFixture[str]
) -> None:
    assert _run(["migrate"], _environ(empty_database)) == cli.EXIT_FAILED
    error = capsys.readouterr().err
    assert test_role.password_variable in error
    assert empty_database.password not in error


def test_a_missing_env_file_fails(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert _run(["migrate", "--env-file", str(tmp_path / "nope.env")], {}) == cli.EXIT_FAILED
    assert "does not exist" in capsys.readouterr().err


def test_an_unreachable_database_fails_without_showing_the_password(capsys: pytest.CaptureFixture[str]) -> None:
    environ = {"POSTGRES_PORT": "1", "POSTGRES_PASSWORD": FAKE_PASSWORD}
    assert _run(["migrate", "--status"], environ) == cli.EXIT_FAILED
    error = capsys.readouterr().err
    assert "database error" in error
    assert FAKE_PASSWORD not in error


# ##################################################################################################
# #######################################     CONSUME     ##########################################
# ##################################################################################################


SIGNAL_DELAY_SECONDS = 3.0


@pytest.fixture
def restore_signal_handlers() -> Iterator[None]:
    """Put back the SIGTERM and SIGINT handlers that ``consume`` replaces."""
    saved = {stop_signal: signal.getsignal(stop_signal) for stop_signal in cli.STOP_SIGNALS}
    yield
    for stop_signal, handler in saved.items():
        signal.signal(stop_signal, handler)


def _free_port() -> int:
    """Return a TCP port that is free on the loopback interface right now."""
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port: int = probe.getsockname()[1]
        return port


def test_consume_migrates_runs_and_stops_cleanly_on_sigterm(
    empty_database: DatabaseSettings,
    test_role: LoginRole,
    kafka_namespace: KafkaNamespace,
    restore_signal_handlers: None,
    capsys: pytest.CaptureFixture[str],
) -> None:
    environ = {
        **_environ(empty_database),
        test_role.password_variable: FAKE_PASSWORD,
        "KAFKA_BOOTSTRAP_SERVERS": kafka_namespace.bootstrap_servers,
        "KAFKA_GROUP_ID": f"{kafka_namespace.prefix}.group",
        "KAFKA_TOPIC_PATTERN": kafka_namespace.pattern,
        "KAFKA_DLQ_TOPIC": f"{kafka_namespace.prefix}.dlq",
        "METRICS_PORT": str(_free_port()),
    }
    timer = threading.Timer(SIGNAL_DELAY_SECONDS, os.kill, (os.getpid(), signal.SIGTERM))
    timer.start()
    try:
        assert _run(["consume"], environ) == cli.EXIT_OK
    finally:
        timer.cancel()
    # every line of `docker logs` is JSON, including the migrate step that ran before consuming
    lines = capsys.readouterr().out.splitlines()
    messages = [json.loads(line)["message"] for line in lines]
    assert "applied 0001_streaming_schema" in messages
    assert "consumer stopped" in messages
