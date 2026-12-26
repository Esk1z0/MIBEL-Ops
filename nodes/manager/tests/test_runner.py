"""ConsumerRunner: store, commit only after storing, survive a database outage, stop cleanly (A-32)."""

from __future__ import annotations

import json
import threading
import time
from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timezone

import psycopg
import pytest
from confluent_kafka import Consumer, KafkaError, KafkaException, Producer, TopicPartition
from mibel_common.contracts.wire import CaptureMode, DlqSample, Nature, encode_batch, encode_dlq, make_row
from psycopg import sql

from conftest import KafkaNamespace
from mibel_manager.consumer.metrics import ConsumerMetrics
from mibel_manager.consumer.runner import LAG_INTERVAL_SECONDS, ConsumerRunner
from mibel_manager.settings import DatabaseSettings, KafkaSettings


UTC = timezone.utc
TOPIC = "mibel.raw.synthetic"
DLQ_TOPIC = "mibel.dlq"
INTEGRATION_TIMEOUT_SECONDS = 30.0


# ##################################################################################################
# ####################################     FAKE KAFKA     ##########################################
# ##################################################################################################


@dataclass
class FakeError:
    """A Kafka error event as ``confluent_kafka.KafkaError`` exposes it."""

    error_code: int
    is_fatal: bool = False

    def code(self) -> int:
        return self.error_code

    def fatal(self) -> bool:
        return self.is_fatal

    def str(self) -> str:
        return f"fake error {self.error_code}"


@dataclass
class FakeMessage:
    """A consumed message (or an error event when ``failure`` is set)."""

    message_topic: str
    message_offset: int
    message_value: bytes | None
    failure: FakeError | None = None

    def topic(self) -> str | None:
        return self.message_topic

    def partition(self) -> int | None:
        return 0

    def offset(self) -> int | None:
        return self.message_offset

    def value(self) -> bytes | None:
        return self.message_value

    def error(self) -> KafkaError | None:
        return self.failure  # type: ignore[return-value]


@dataclass
class FakeClock:
    """A monotonic clock moved forward by the fake consumer's waits."""

    now: float = 0.0

    def __call__(self) -> float:
        return self.now


@dataclass
class FakeConsumer:
    """In-memory Kafka consumer: returns the prepared polls, then stops the runner."""

    polls: list[list[FakeMessage]]
    clock: FakeClock
    on_drained: Callable[[], None] = lambda: None
    commits: int = 0
    paused: int = 0
    is_paused: bool = False
    # returned while paused: a partition assigned during the outage that the runner must hand back
    while_paused: list[FakeMessage] = field(default_factory=list)
    closed: bool = False
    watermark_reads: int = 0
    committed_offset: int = 7
    seeks: list[TopicPartition] = field(default_factory=list)
    on_commit: Callable[[], None] = lambda: None

    def subscribe(self, topics: list[str]) -> None:
        self.subscription = topics

    def consume(self, num_messages: int = 1, timeout: float = -1) -> Sequence[FakeMessage]:
        self.clock.now += max(timeout, 0)
        if self.is_paused:
            return [self.while_paused.pop(0)] if self.while_paused else []
        if not self.polls:
            self.on_drained()
            return []
        return self.polls.pop(0)

    def commit(self, *, asynchronous: bool = True) -> list[TopicPartition]:
        self.on_commit()
        self.commits += 1
        return []

    def assignment(self) -> list[TopicPartition]:
        return [TopicPartition(TOPIC, 0)]

    def pause(self, partitions: list[TopicPartition]) -> None:
        self.paused += 1
        self.is_paused = True

    def resume(self, partitions: list[TopicPartition]) -> None:
        self.is_paused = False

    def seek(self, partition: TopicPartition) -> None:
        self.seeks.append(partition)

    def committed(self, partitions: list[TopicPartition], timeout: float = -1) -> list[TopicPartition]:
        return [TopicPartition(TOPIC, 0, self.committed_offset)]

    def get_watermark_offsets(
        self, partition: TopicPartition, timeout: float = -1, cached: bool = False
    ) -> tuple[int, int]:
        self.watermark_reads += 1
        return (0, 10)

    def close(self) -> None:
        self.closed = True


# ##################################################################################################
# ######################################     HELPERS     ###########################################
# ##################################################################################################


def _at(hour: int) -> datetime:
    """Return a UTC time on 1 December 2026."""
    return datetime(2026, 12, 1, hour, tzinfo=UTC)


def _batch_bytes(unit: str = "MW", source: str = "synthetic") -> bytes:
    """Return a valid ``mibel.observations/1`` message with two rows."""
    rows = [make_row(source, "demand", "ES", _at(hour), _at(hour + 1), 100.0, unit) for hour in (10, 11)]
    return encode_batch(
        source=source,
        dataset="demand",
        nature=Nature.OBSERVATION,
        mode=CaptureMode.LIVE,
        ingestor="test-ingestor",
        rows=rows,
        lineage={"connector": "synthetic@1"},
        created_at=_at(12),
    )


def _dlq_bytes() -> bytes:
    """Return a valid ``mibel.dlq/1`` message."""
    return encode_dlq(
        source="synthetic",
        dataset="demand",
        ingestor="test-ingestor",
        rule="DG-E05",
        reason="value out of range",
        samples=[DlqSample("demand", "ES", _at(10), -5.0, "MW")],
        count=1,
        created_at=_at(12),
    )


def _count(settings: DatabaseSettings, table: str) -> int:
    """Return the number of rows of ``table``."""
    with psycopg.connect(**settings.connection_kwargs()) as connection:
        row = connection.execute(sql.SQL("SELECT count(*) FROM {}").format(sql.Identifier(table))).fetchone()
    assert row is not None
    return int(str(row[0]))


def _connector(settings: DatabaseSettings, failures: int = 0) -> Callable[[], psycopg.Connection[tuple[object, ...]]]:
    """Return a connection factory that fails ``failures`` times (database down) before connecting."""
    remaining = [failures]

    def connect() -> psycopg.Connection[tuple[object, ...]]:
        if remaining[0] > 0:
            remaining[0] -= 1
            raise psycopg.OperationalError("connection refused (simulated)")
        return psycopg.connect(**settings.connection_kwargs(), autocommit=True)

    return connect


@dataclass
class Harness:
    """A runner wired to a fake consumer, with the pieces the tests inspect."""

    runner: ConsumerRunner
    consumer: FakeConsumer
    metrics: ConsumerMetrics


def _harness(polls: list[list[FakeMessage]], settings: DatabaseSettings, failures: int = 0) -> Harness:
    """Build a runner over a fake consumer that stops it once every poll has been returned."""
    clock = FakeClock()
    consumer = FakeConsumer(polls=polls, clock=clock)
    metrics = ConsumerMetrics()
    runner = ConsumerRunner(
        consumer=consumer,
        connect=_connector(settings, failures),
        subscription=[r"^mibel\.raw\..*", DLQ_TOPIC],
        metrics=metrics,
        clock=clock,
    )
    consumer.on_drained = runner.stop
    return Harness(runner, consumer, metrics)


def _metric(metrics: ConsumerMetrics, name: str, labels: dict[str, str] | None = None) -> float | None:
    """Return one sample of the runner's metrics."""
    return metrics.registry.get_sample_value(name, labels or {})


# ##################################################################################################
# #####################################     STORING     ############################################
# ##################################################################################################


def test_each_kind_of_message_goes_to_its_table(migrated_database: DatabaseSettings) -> None:
    poll = [
        FakeMessage(TOPIC, 0, _batch_bytes()),
        FakeMessage(DLQ_TOPIC, 1, _dlq_bytes()),
        FakeMessage(TOPIC, 2, b"{not json"),
    ]
    harness = _harness([poll], migrated_database)
    harness.runner.run()
    assert _count(migrated_database, "observations") == 2
    assert _count(migrated_database, "dlq_events") == 1
    assert _count(migrated_database, "rejected_messages") == 1
    assert harness.consumer.commits == 1
    assert harness.consumer.closed
    assert _metric(harness.metrics, "mibel_consumer_messages_total", {"kind": "rejected"}) == 1


def test_offsets_are_committed_only_after_storing(migrated_database: DatabaseSettings) -> None:
    harness = _harness([[FakeMessage(TOPIC, 0, _batch_bytes())]], migrated_database)
    rows_at_commit: list[int] = []
    harness.consumer.on_commit = lambda: rows_at_commit.append(_count(migrated_database, "observations"))
    harness.runner.run()
    assert rows_at_commit == [2]


def test_a_poll_without_messages_commits_nothing(migrated_database: DatabaseSettings) -> None:
    harness = _harness([[]], migrated_database)
    harness.runner.run()
    assert harness.consumer.commits == 0


def test_a_value_the_database_refuses_is_rejected_and_the_consumer_moves_on(
    migrated_database: DatabaseSettings,
) -> None:
    poll = [FakeMessage(TOPIC, 0, _batch_bytes(unit="M\u0000W")), FakeMessage(TOPIC, 1, _batch_bytes(source="other"))]
    harness = _harness([poll], migrated_database)
    harness.runner.run()
    with psycopg.connect(**migrated_database.connection_kwargs()) as connection:
        reason = connection.execute("SELECT reason FROM rejected_messages").fetchone()
    assert reason is not None
    assert str(reason[0]).startswith("database refused the message")
    assert _count(migrated_database, "observations") == 2
    assert harness.consumer.commits == 1


# ##################################################################################################
# ##################################     DATABASE OUTAGE     #######################################
# ##################################################################################################


def test_a_database_outage_pauses_retries_and_loses_nothing(migrated_database: DatabaseSettings) -> None:
    harness = _harness([[FakeMessage(TOPIC, 0, _batch_bytes())]], migrated_database, failures=2)
    harness.runner.run()
    assert harness.consumer.paused == 2
    assert _metric(harness.metrics, "mibel_consumer_database_errors_total") == 2
    assert _count(migrated_database, "observations") == 2
    assert harness.consumer.commits == 1


def test_stopping_during_an_outage_commits_nothing(migrated_database: DatabaseSettings) -> None:
    harness = _harness([[FakeMessage(TOPIC, 0, _batch_bytes())]], migrated_database, failures=1000)
    harness.consumer.on_commit = harness.runner.stop
    original_pause = harness.consumer.pause

    def pause_then_stop(partitions: list[TopicPartition]) -> None:
        original_pause(partitions)
        harness.runner.stop()

    harness.consumer.pause = pause_then_stop  # type: ignore[method-assign]
    harness.runner.run()
    assert harness.consumer.commits == 0
    assert harness.consumer.closed


def test_a_message_received_while_paused_is_handed_back(migrated_database: DatabaseSettings) -> None:
    harness = _harness([[FakeMessage(TOPIC, 0, _batch_bytes())]], migrated_database, failures=1)
    harness.consumer.while_paused.append(FakeMessage(TOPIC, 5, _batch_bytes()))
    harness.runner.run()
    assert [(seek.topic, seek.offset) for seek in harness.consumer.seeks] == [(TOPIC, 5)]


# ##################################################################################################
# ##################################     KAFKA EVENTS, LAG     #####################################
# ##################################################################################################


def test_a_transient_kafka_error_is_skipped(migrated_database: DatabaseSettings) -> None:
    error = FakeMessage(TOPIC, 0, None, failure=FakeError(KafkaError._TRANSPORT))
    harness = _harness([[error]], migrated_database)
    harness.runner.run()
    assert harness.consumer.commits == 0


def test_a_fatal_kafka_error_stops_the_runner(migrated_database: DatabaseSettings) -> None:
    error = FakeMessage(TOPIC, 0, None, failure=FakeError(KafkaError._FATAL, is_fatal=True))
    harness = _harness([[error]], migrated_database)
    with pytest.raises(KafkaException):
        harness.runner.run()
    assert harness.consumer.closed


def test_the_lag_is_read_at_most_once_a_minute(migrated_database: DatabaseSettings) -> None:
    # each empty poll moves the fake clock 1 s: 70 polls → readings at 0 s and 60 s only
    harness = _harness([[] for _ in range(70)], migrated_database)
    harness.runner.run()
    assert _metric(harness.metrics, "mibel_consumer_lag_messages", {"topic": TOPIC, "partition": "0"}) == 3
    assert harness.consumer.watermark_reads == 2
    assert LAG_INTERVAL_SECONDS == 60.0


def test_the_lag_counts_every_message_when_nothing_is_committed(migrated_database: DatabaseSettings) -> None:
    harness = _harness([[]], migrated_database)
    harness.consumer.committed_offset = -1001  # librdkafka's OFFSET_INVALID
    harness.runner.run()
    assert _metric(harness.metrics, "mibel_consumer_lag_messages", {"topic": TOPIC, "partition": "0"}) == 10


# ##################################################################################################
# ##############################     REAL KAFKA (INTEGRATION)     ##################################
# ##################################################################################################


@pytest.fixture
def produced(kafka_namespace: KafkaNamespace) -> Iterator[KafkaNamespace]:
    """Produce one batch, one DLQ message and one broken message into a throwaway namespace."""
    producer = Producer({"bootstrap.servers": kafka_namespace.bootstrap_servers})
    producer.produce(kafka_namespace.raw_topic("synthetic"), _batch_bytes())
    producer.produce(kafka_namespace.raw_topic("synthetic"), b"{broken")
    producer.produce(f"{kafka_namespace.prefix}.dlq", _dlq_bytes())
    assert producer.flush(10) == 0
    yield kafka_namespace


def test_messages_flow_from_kafka_to_the_database(
    migrated_database: DatabaseSettings, produced: KafkaNamespace
) -> None:
    settings = KafkaSettings(
        bootstrap_servers=produced.bootstrap_servers,
        group_id=f"{produced.prefix}.group",
        topic_pattern=produced.pattern,
        dlq_topic=f"{produced.prefix}.dlq",
    )
    consumer = Consumer(settings.consumer_config())
    runner = ConsumerRunner(
        consumer=consumer,
        connect=_connector(migrated_database),
        subscription=settings.subscription(),
        metrics=ConsumerMetrics(),
    )
    thread = threading.Thread(target=runner.run)
    thread.start()
    try:
        _wait_until(
            lambda: _count(migrated_database, "rejected_messages") == 1 and _count(migrated_database, "dlq_events") == 1
        )
    finally:
        runner.stop()
        thread.join(INTEGRATION_TIMEOUT_SECONDS)
    assert _count(migrated_database, "observations") == 2
    assert _committed_offsets(settings, produced) == 2


def test_the_lag_is_zero_after_a_restart_with_nothing_new(
    migrated_database: DatabaseSettings, produced: KafkaNamespace
) -> None:
    # regression: after a rebalance position() is unknown for idle partitions; the lag must still be 0
    settings = KafkaSettings(
        bootstrap_servers=produced.bootstrap_servers,
        group_id=f"{produced.prefix}.group",
        topic_pattern=produced.pattern,
        dlq_topic=f"{produced.prefix}.dlq",
    )
    _consume_until_stored(settings, migrated_database)
    metrics = ConsumerMetrics()
    runner = ConsumerRunner(
        consumer=Consumer(settings.consumer_config()),
        connect=_connector(migrated_database),
        subscription=settings.subscription(),
        metrics=metrics,
    )
    labels = {"topic": produced.raw_topic("synthetic"), "partition": "0"}
    # the second runner of the same group gets the partitions again (a rebalance) with nothing new to read
    thread = threading.Thread(target=runner.run)
    thread.start()
    try:
        _wait_until(lambda: metrics.registry.get_sample_value("mibel_consumer_lag_messages", labels) is not None)
    finally:
        runner.stop()
        thread.join(INTEGRATION_TIMEOUT_SECONDS)
    assert metrics.registry.get_sample_value("mibel_consumer_lag_messages", labels) == 0


def _consume_until_stored(settings: KafkaSettings, database: DatabaseSettings) -> None:
    """Run a runner until the produced batch, DLQ and broken message are stored, then stop it."""
    runner = ConsumerRunner(
        consumer=Consumer(settings.consumer_config()),
        connect=_connector(database),
        subscription=settings.subscription(),
        metrics=ConsumerMetrics(),
    )
    thread = threading.Thread(target=runner.run)
    thread.start()
    try:
        _wait_until(lambda: _count(database, "rejected_messages") == 1 and _count(database, "dlq_events") == 1)
    finally:
        runner.stop()
        thread.join(INTEGRATION_TIMEOUT_SECONDS)


def _wait_until(condition: Callable[[], bool]) -> None:
    """Poll ``condition`` until it holds or ``INTEGRATION_TIMEOUT_SECONDS`` pass."""
    deadline = time.monotonic() + INTEGRATION_TIMEOUT_SECONDS
    while not condition():
        if time.monotonic() > deadline:
            raise AssertionError("the expected state was not reached in time")
        time.sleep(0.5)


def _committed_offsets(settings: KafkaSettings, namespace: KafkaNamespace) -> int:
    """Return the committed offset of the group on the raw topic (next message to read)."""
    reader = Consumer({**settings.consumer_config(), "group.id": settings.group_id})
    try:
        committed = reader.committed([TopicPartition(namespace.raw_topic("synthetic"), 0)], timeout=10)
    finally:
        reader.close()
    return committed[0].offset


def test_payloads_are_never_logged(migrated_database: DatabaseSettings, caplog: pytest.LogCaptureFixture) -> None:
    secret_like = b'{"contract": "mibel.dlq/1", "token": "DO-NOT-LOG"}'
    harness = _harness([[FakeMessage(TOPIC, 0, secret_like)]], migrated_database)
    with caplog.at_level("INFO"):
        harness.runner.run()
    logged = json.dumps([vars(record) for record in caplog.records], default=str)
    assert "DO-NOT-LOG" not in logged
