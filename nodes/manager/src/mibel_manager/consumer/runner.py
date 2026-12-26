"""The consumer loop: Kafka → decode → TimescaleDB → commit offsets.

    loop until stop():
        consume up to POLL_MAX_MESSAGES (POLL_TIMEOUT_SECONDS)
        each message, in order:  decode (mibel_common.contracts.wire)
            BatchMessage   → StreamWriter.store_batch
            DlqMessage     → StreamWriter.store_dlq
            ContractError  → StreamWriter.store_rejected        (the consumer moves on)
            database down  → pause partitions, keep polling, reconnect with backoff, retry the same message
            database refuses the message → stored as rejected with its SQLSTATE
        commit offsets synchronously (only after every message of the poll is stored)
        every LAG_INTERVAL_SECONDS: update the lag gauges

Kafka delivers at least once and every insert is idempotent, so each row is stored once (A-32). The
partitions are paused, not abandoned, while the database is down: the consumer keeps polling, so Kafka
does not drop it from the group after ``max.poll.interval.ms``.

References: A-32 in docs/06_technical_decisions.md · docs/03_diagrams.md §4.2 (component and run-time flow).
"""

from __future__ import annotations

import logging
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from enum import Enum
from typing import Literal, Protocol

import psycopg
from confluent_kafka import KafkaError, KafkaException, TopicPartition
from mibel_common.contracts.wire import BatchMessage, ContractError, decode_message

from mibel_manager.consumer.metrics import ConsumerMetrics
from mibel_manager.storage.writer import RejectedMessage, StreamWriter


# ##################################################################################################
# #######################################     CONSTANTS     ########################################
# ##################################################################################################


POLL_MAX_MESSAGES = 100
POLL_TIMEOUT_SECONDS = 1.0
LAG_INTERVAL_SECONDS = 60.0
WATERMARK_TIMEOUT_SECONDS = 5.0
RETRY_FIRST_SECONDS = 1.0
RETRY_MAX_SECONDS = 30.0
COMMITTED_TIMEOUT_SECONDS = 5.0

LOGGER = logging.getLogger("mibel_manager.consumer")


# ##################################################################################################
# #########################################     TYPES     ##########################################
# ##################################################################################################


class KafkaMessage(Protocol):
    """The part of ``confluent_kafka.Message`` the runner uses."""

    def topic(self) -> str | None: ...
    def partition(self) -> int | None: ...
    def offset(self) -> int | None: ...
    def value(self) -> bytes | None: ...
    def error(self) -> KafkaError | None: ...


class KafkaConsumer(Protocol):
    """The part of ``confluent_kafka.Consumer`` the runner uses (tests pass an in-memory fake)."""

    def subscribe(self, topics: list[str]) -> None: ...
    def consume(self, num_messages: int = ..., timeout: float = ...) -> Sequence[KafkaMessage]: ...
    def commit(self, *, asynchronous: Literal[False]) -> list[TopicPartition]: ...
    def assignment(self) -> list[TopicPartition]: ...
    def pause(self, partitions: list[TopicPartition]) -> None: ...
    def resume(self, partitions: list[TopicPartition]) -> None: ...
    def seek(self, partition: TopicPartition) -> None: ...
    def committed(self, partitions: list[TopicPartition], timeout: float = ...) -> list[TopicPartition]: ...
    def get_watermark_offsets(
        self, partition: TopicPartition, timeout: float = ..., cached: bool = ...
    ) -> tuple[int, int]: ...
    def close(self) -> None: ...


ConnectionFactory = Callable[[], psycopg.Connection[tuple[object, ...]]]


class Outcome(str, Enum):
    """What happened to one consumed message."""

    BATCH = "batch"
    DLQ = "dlq"
    REJECTED = "rejected"


@dataclass
class PollSummary:
    """Counts of one poll, logged as a single line."""

    batches: int = 0
    dlq_messages: int = 0
    rejected: int = 0
    stored_rows: int = 0
    duplicate_rows: int = 0

    @property
    def processed(self) -> int:
        """Return how many messages the poll stored, in any table."""
        return self.batches + self.dlq_messages + self.rejected


# ##################################################################################################
# #######################################     PUBLIC API     #######################################
# ##################################################################################################


class ConsumerRunner:
    """Run the consumer loop until ``stop()`` is called (by a signal handler or a test)."""

    def __init__(
        self,
        consumer: KafkaConsumer,
        connect: ConnectionFactory,
        subscription: list[str],
        metrics: ConsumerMetrics,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._consumer = consumer
        self._connect = connect
        self._subscription = subscription
        self._metrics = metrics
        self._clock = clock
        self._connection: psycopg.Connection[tuple[object, ...]] | None = None
        self._is_stopping = False
        self._next_lag_update = 0.0

    def run(self) -> None:
        """Subscribe and process messages until stopped; always closes the consumer and the connection.

        Raises:
            KafkaException: Kafka reported a fatal error; the process should exit and be restarted.
        """
        self._consumer.subscribe(self._subscription)
        LOGGER.info("consumer started", extra={"subscription": self._subscription})
        try:
            while not self._is_stopping:
                self._poll_once()
        finally:
            self._close()
        LOGGER.info("consumer stopped")

    def stop(self) -> None:
        """Ask the loop to finish the current poll, commit and return; safe to call from a signal handler."""
        self._is_stopping = True

    # --- one poll ---

    def _poll_once(self) -> None:
        """Consume, store and commit one poll of messages; update the lag when it is due."""
        messages = self._consumer.consume(num_messages=POLL_MAX_MESSAGES, timeout=POLL_TIMEOUT_SECONDS)
        summary = PollSummary()
        for message in messages:
            if _is_error(message):
                continue
            outcome = self._store_with_retry(message, summary)
            if outcome is None:
                return  # stopped while the database was down: nothing is committed, Kafka redelivers
        if summary.processed:
            self._commit()
            _log_summary(summary)
        self._update_lag_if_due()

    def _store_with_retry(self, message: KafkaMessage, summary: PollSummary) -> Outcome | None:
        """Store one message, waiting for the database as long as it is down; ``None`` if stopped meanwhile."""
        retry_seconds = RETRY_FIRST_SECONDS
        while not self._is_stopping:
            try:
                return self._store(message, summary)
            except (psycopg.OperationalError, psycopg.InterfaceError) as exc:
                self._metrics.record_database_error()
                LOGGER.warning(
                    "database unavailable; partitions paused",
                    extra={"error": type(exc).__name__, "retry_in_seconds": retry_seconds},
                )
                self._drop_connection()
                self._wait_paused(retry_seconds)
                retry_seconds = min(retry_seconds * 2, RETRY_MAX_SECONDS)
        return None

    def _store(self, message: KafkaMessage, summary: PollSummary) -> Outcome:
        """Decode and store one message; a message the database refuses is stored as rejected."""
        writer = StreamWriter(self._open_connection())
        payload = message.value() or b""
        try:
            decoded = decode_message(payload)
        except ContractError as exc:
            return self._reject(writer, message, str(exc), summary)
        try:
            if isinstance(decoded, BatchMessage):
                result = writer.store_batch(decoded)
                self._metrics.record_batch(decoded.source, result)
                summary.batches += 1
                summary.stored_rows += result.stored_rows
                summary.duplicate_rows += result.duplicate_rows
                return Outcome.BATCH
            writer.store_dlq(decoded)
            self._metrics.record_dlq()
            summary.dlq_messages += 1
            return Outcome.DLQ
        except (psycopg.OperationalError, psycopg.InterfaceError):
            raise
        except psycopg.Error as exc:
            # a value the decoder accepted but a column does not: keep it visible and move on
            # psycopg refuses some values itself (a NUL character in text), without a SQLSTATE
            refusal = f"SQLSTATE {exc.sqlstate}" if exc.sqlstate else type(exc).__name__
            reason = f"database refused the message: {refusal}"
            return self._reject(writer, message, reason, summary)

    def _reject(self, writer: StreamWriter, message: KafkaMessage, reason: str, summary: PollSummary) -> Outcome:
        """Store a message that cannot be stored as data, and count it."""
        rejected = RejectedMessage(
            topic=message.topic() or "",
            partition=message.partition() or 0,
            offset=message.offset() or 0,
            reason=reason,
            payload=message.value() or b"",
        )
        writer.store_rejected(rejected)
        self._metrics.record_rejected(rejected.topic)
        summary.rejected += 1
        LOGGER.warning(
            "message rejected",
            extra={
                "topic": rejected.topic,
                "partition": rejected.partition,
                "offset": rejected.offset,
                "reason": reason,
            },
        )
        return Outcome.REJECTED

    # --- kafka ---

    def _commit(self) -> None:
        """Commit the offsets of everything consumed so far; a failed commit only means redelivery."""
        try:
            self._consumer.commit(asynchronous=False)
        except KafkaException as exc:
            LOGGER.warning("offset commit failed; the messages will be delivered again", extra={"error": str(exc)})
            return
        self._metrics.record_commit(time.time())

    def _wait_paused(self, seconds: float) -> None:
        """Wait with every assigned partition paused, polling so Kafka keeps the consumer in its group."""
        partitions = self._consumer.assignment()
        self._consumer.pause(partitions)
        deadline = self._clock() + seconds
        while not self._is_stopping and self._clock() < deadline:
            # paused partitions return nothing; a partition assigned meanwhile might, so hand it back
            for message in self._consumer.consume(num_messages=1, timeout=POLL_TIMEOUT_SECONDS):
                self._hand_back(message)
        self._consumer.resume(self._consumer.assignment())

    def _hand_back(self, message: KafkaMessage) -> None:
        """Seek a message received while paused back to its offset, so it is consumed again later."""
        topic = message.topic()
        partition = message.partition()
        offset = message.offset()
        if topic is None or partition is None or offset is None:
            return
        position = TopicPartition(topic, partition, offset)
        self._consumer.seek(position)
        self._consumer.pause([TopicPartition(topic, partition)])

    def _update_lag_if_due(self) -> None:
        """Set the lag gauge of every assigned partition, at most once per ``LAG_INTERVAL_SECONDS``."""
        now = self._clock()
        if now < self._next_lag_update:
            return
        partitions = self._consumer.assignment()
        if not partitions:
            return  # not assigned yet: try again on the next poll, so the gauge appears without a minute's wait
        self._next_lag_update = now + LAG_INTERVAL_SECONDS
        try:
            # committed, not position: offsets are committed after storing, so this is exactly "not stored
            # yet", and it survives a rebalance (position() is unknown until a partition gets new messages)
            committed_offsets = self._consumer.committed(partitions, timeout=COMMITTED_TIMEOUT_SECONDS)
            for committed in committed_offsets:
                self._metrics.set_lag(committed.topic, committed.partition, self._lag_of(committed))
        except KafkaException as exc:
            LOGGER.warning("could not read the lag", extra={"error": str(exc)})

    def _lag_of(self, committed: TopicPartition) -> int:
        """Return how many messages of one partition come after its committed offset (all, if none)."""
        low, high = self._consumer.get_watermark_offsets(
            TopicPartition(committed.topic, committed.partition),
            timeout=WATERMARK_TIMEOUT_SECONDS,
        )
        # a negative offset is librdkafka's "nothing committed yet" (OFFSET_INVALID)
        start = committed.offset if committed.offset >= 0 else low
        return max(high - start, 0)

    # --- database ---

    def _open_connection(self) -> psycopg.Connection[tuple[object, ...]]:
        """Return the open connection, connecting first if there is none."""
        if self._connection is None or self._connection.closed:
            self._connection = self._connect()
        return self._connection

    def _drop_connection(self) -> None:
        """Close a connection that failed, so the next attempt opens a new one."""
        if self._connection is not None:
            self._connection.close()
        self._connection = None

    def _close(self) -> None:
        """Close the Kafka consumer (it leaves the group) and the database connection."""
        self._consumer.close()
        self._drop_connection()


# ##################################################################################################
# ####################################     PRIVATE HELPERS     #####################################
# ##################################################################################################


def _is_error(message: KafkaMessage) -> bool:
    """Whether a consumed item is an error event, not a message; a fatal error is raised.

    Raises:
        KafkaException: the error is fatal (librdkafka cannot recover); the process must exit.
    """
    error = message.error()
    if error is None:
        return False
    if error.fatal():
        raise KafkaException(error)
    if error.code() != KafkaError._PARTITION_EOF:
        # transient (broker down, rebalance…): librdkafka retries by itself
        LOGGER.warning("kafka reported an error", extra={"error": error.str()})
    return True


def _log_summary(summary: PollSummary) -> None:
    """Log one line with what a poll stored."""
    LOGGER.info(
        "poll stored",
        extra={
            "batches": summary.batches,
            "dlq_messages": summary.dlq_messages,
            "rejected": summary.rejected,
            "stored_rows": summary.stored_rows,
            "duplicate_rows": summary.duplicate_rows,
        },
    )
