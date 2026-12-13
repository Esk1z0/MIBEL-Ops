"""Settings: database connection from the environment, passwords never exposed (AGENTS.md §3)."""

from __future__ import annotations

from pathlib import Path

import pytest

from mibel_manager.settings import (
    ConfigError,
    DatabaseSettings,
    KafkaSettings,
    MetricsSettings,
    load_database_settings,
    load_kafka_settings,
    load_metrics_settings,
    merge_environment,
    read_env_file,
    read_secret,
)


FAKE_PASSWORD = "FAKE-PASSWORD-123"


# ##################################################################################################
# ######################################     DEFAULTS     ##########################################
# ##################################################################################################


def test_only_the_password_is_required() -> None:
    settings = load_database_settings({"POSTGRES_PASSWORD": FAKE_PASSWORD})
    assert settings == DatabaseSettings("localhost", 5432, "mibel", "mibel", FAKE_PASSWORD)


def test_every_value_comes_from_the_compose_variables() -> None:
    environ = {
        "POSTGRES_HOST": "timescaledb",
        "POSTGRES_PORT": "6543",
        "POSTGRES_DB": "other",
        "POSTGRES_USER": "owner",
        "POSTGRES_PASSWORD": FAKE_PASSWORD,
    }
    settings = load_database_settings(environ)
    assert settings.describe() == "owner@timescaledb:6543/other"
    assert settings.connection_kwargs()["dbname"] == "other"


def test_empty_optional_values_fall_back_to_the_defaults() -> None:
    environ = {"POSTGRES_HOST": "", "POSTGRES_PORT": "", "POSTGRES_PASSWORD": FAKE_PASSWORD}
    settings = load_database_settings(environ)
    assert settings.host == "localhost"
    assert settings.port == 5432


# ##################################################################################################
# ######################################     SECRETS     ###########################################
# ##################################################################################################


def test_password_never_appears_in_repr_or_description() -> None:
    settings = load_database_settings({"POSTGRES_PASSWORD": FAKE_PASSWORD})
    assert FAKE_PASSWORD not in repr(settings)
    assert FAKE_PASSWORD not in settings.describe()
    assert settings.connection_kwargs()["password"] == FAKE_PASSWORD


@pytest.mark.parametrize("value", [None, "", "   "])
def test_missing_password_is_a_config_error(value: str | None) -> None:
    environ = {} if value is None else {"POSTGRES_PASSWORD": value}
    with pytest.raises(ConfigError, match="POSTGRES_PASSWORD is not set"):
        load_database_settings(environ)


def test_placeholder_password_is_refused() -> None:
    with pytest.raises(ConfigError, match="placeholder"):
        read_secret({"POSTGRES_PASSWORD": "<choose-a-password>"}, "POSTGRES_PASSWORD")


# ##################################################################################################
# #######################################     PORT     #############################################
# ##################################################################################################


@pytest.mark.parametrize("port", ["abc", "0", "70000", "-1"])
def test_invalid_port_is_a_config_error(port: str) -> None:
    with pytest.raises(ConfigError, match="POSTGRES_PORT"):
        load_database_settings({"POSTGRES_PORT": port, "POSTGRES_PASSWORD": FAKE_PASSWORD})


# ##################################################################################################
# ####################################     ENV FILE     ############################################
# ##################################################################################################


def test_env_file_skips_comments_and_strips_quotes(tmp_path: Path) -> None:
    env_file = tmp_path / ".env"
    env_file.write_text(
        '# comment\n\nPOSTGRES_DB=mibel\nPOSTGRES_PASSWORD="FAKE=1"\nnot a variable\n',
        encoding="utf-8",
    )
    assert read_env_file(env_file) == {"POSTGRES_DB": "mibel", "POSTGRES_PASSWORD": "FAKE=1"}


def test_a_missing_env_file_is_a_config_error(tmp_path: Path) -> None:
    with pytest.raises(ConfigError, match="does not exist"):
        read_env_file(tmp_path / ".env")


def test_the_process_environment_wins_over_the_env_file(tmp_path: Path) -> None:
    env_file = tmp_path / ".env"
    env_file.write_text("POSTGRES_HOST=localhost\nPOSTGRES_DB=mibel\n", encoding="utf-8")
    merged = merge_environment(env_file, {"POSTGRES_HOST": "timescaledb"})
    assert merged == {"POSTGRES_HOST": "timescaledb", "POSTGRES_DB": "mibel"}


def test_without_env_file_only_the_process_environment_is_used() -> None:
    assert merge_environment(None, {"POSTGRES_DB": "other"}) == {"POSTGRES_DB": "other"}


# ##################################################################################################
# ######################################     KAFKA     #############################################
# ##################################################################################################


def test_kafka_defaults_reach_the_compose_broker_from_the_host() -> None:
    settings = load_kafka_settings({})
    assert settings == KafkaSettings("localhost:9092", "mibel-manager", r"^mibel\.raw\..*", "mibel.dlq")
    assert settings.subscription() == [r"^mibel\.raw\..*", "mibel.dlq"]


def test_kafka_values_come_from_the_environment() -> None:
    environ = {
        "KAFKA_BOOTSTRAP_SERVERS": "kafka:19092",
        "KAFKA_GROUP_ID": "other-group",
        "KAFKA_TOPIC_PATTERN": r"^test\..*",
        "KAFKA_DLQ_TOPIC": "test.dlq",
    }
    assert load_kafka_settings(environ) == KafkaSettings("kafka:19092", "other-group", r"^test\..*", "test.dlq")


def test_offsets_are_committed_by_hand_from_the_oldest_message() -> None:
    config = load_kafka_settings({}).consumer_config()
    assert config["enable.auto.commit"] is False
    assert config["auto.offset.reset"] == "earliest"
    assert config["group.id"] == "mibel-manager"


@pytest.mark.parametrize(
    ("pattern", "reason"),
    [("mibel.raw.esios", "must start with"), ("^mibel.raw.(", "not a valid regular expression")],
)
def test_a_bad_topic_pattern_is_a_config_error(pattern: str, reason: str) -> None:
    with pytest.raises(ConfigError, match=reason):
        load_kafka_settings({"KAFKA_TOPIC_PATTERN": pattern})


# ##################################################################################################
# #####################################     METRICS     ############################################
# ##################################################################################################


def test_metrics_listen_on_loopback_by_default() -> None:
    assert load_metrics_settings({}) == MetricsSettings("127.0.0.1", 9108)


def test_metrics_address_comes_from_the_environment() -> None:
    assert load_metrics_settings({"METRICS_HOST": "0.0.0.0", "METRICS_PORT": "9200"}) == MetricsSettings(
        "0.0.0.0", 9200
    )


def test_an_invalid_metrics_port_names_its_variable() -> None:
    with pytest.raises(ConfigError, match="METRICS_PORT must be between"):
        load_metrics_settings({"METRICS_PORT": "0"})
