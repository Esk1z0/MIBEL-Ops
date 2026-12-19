"""Prometheus metrics of the consumer: health of the pipeline, never market data.

Served on ``/metrics`` (``METRICS_HOST:METRICS_PORT``) and scraped by Prometheus from M4. Low cardinality on
purpose: labels are the message kind, the source and the topic, never row values. Each ``ConsumerMetrics``
owns its registry, so tests do not share state.

References: A-32 in docs/06_technical_decisions.md · docs/03_diagrams.md §4.2.
"""

from __future__ import annotations

from enum import Enum

from prometheus_client import CollectorRegistry, Counter, Gauge, start_http_server

from mibel_manager.settings import MetricsSettings
from mibel_manager.storage.writer import BatchResult


# ##################################################################################################
# #######################################     CONSTANTS     ########################################
# ##################################################################################################


PREFIX = "mibel_consumer"


# ##################################################################################################
# #########################################     TYPES     ##########################################
# ##################################################################################################


class MessageKind(str, Enum):
    """What a consumed message turned out to be."""

    BATCH = "batch"
    DLQ = "dlq"
    REJECTED = "rejected"


class RowOutcome(str, Enum):
    """What happened to one observation row of a batch."""

    STORED = "stored"
    DUPLICATE = "duplicate"


# ##################################################################################################
# #######################################     PUBLIC API     #######################################
# ##################################################################################################


class ConsumerMetrics:
    """Counters and gauges of one consumer process."""

    def __init__(self, registry: CollectorRegistry | None = None) -> None:
        self.registry = registry if registry is not None else CollectorRegistry()
        self._messages = Counter(
            f"{PREFIX}_messages_total",
            "Kafka messages consumed, by what they turned out to be",
            ["kind"],
            registry=self.registry,
        )
        self._rows = Counter(
            f"{PREFIX}_observation_rows_total",
            "Observation rows of the consumed batches, stored or already present (DG-G01)",
            ["source", "outcome"],
            registry=self.registry,
        )
        self._rejected = Counter(
            f"{PREFIX}_rejected_messages_total",
            "Messages that broke their contract, by topic",
            ["topic"],
            registry=self.registry,
        )
        self._database_errors = Counter(
            f"{PREFIX}_database_errors_total",
            "Failed attempts to reach or write the database (the messages are retried)",
            registry=self.registry,
        )
        self._lag = Gauge(
            f"{PREFIX}_lag_messages",
            "Messages in Kafka not yet stored, by topic and partition",
            ["topic", "partition"],
            registry=self.registry,
        )
        self._last_commit = Gauge(
            f"{PREFIX}_last_commit_timestamp_seconds",
            "Unix time of the last offset commit",
            registry=self.registry,
        )

    # --- recording ---

    def record_batch(self, source: str, result: BatchResult) -> None:
        """Count a stored batch and its new and duplicate rows."""
        self._messages.labels(kind=MessageKind.BATCH.value).inc()
        self._rows.labels(source=source, outcome=RowOutcome.STORED.value).inc(result.stored_rows)
        self._rows.labels(source=source, outcome=RowOutcome.DUPLICATE.value).inc(result.duplicate_rows)

    def record_dlq(self) -> None:
        """Count a stored DLQ message."""
        self._messages.labels(kind=MessageKind.DLQ.value).inc()

    def record_rejected(self, topic: str) -> None:
        """Count a message that broke its contract."""
        self._messages.labels(kind=MessageKind.REJECTED.value).inc()
        self._rejected.labels(topic=topic).inc()

    def record_database_error(self) -> None:
        """Count a failed attempt to reach or write the database."""
        self._database_errors.inc()

    def set_lag(self, topic: str, partition: int, lag: int) -> None:
        """Set how many messages of one partition are still waiting."""
        self._lag.labels(topic=topic, partition=str(partition)).set(lag)

    def record_commit(self, unix_time: float) -> None:
        """Record when offsets were last committed."""
        self._last_commit.set(unix_time)


def start_metrics_server(settings: MetricsSettings, metrics: ConsumerMetrics) -> None:
    """Serve ``/metrics`` on ``settings.host:settings.port`` in a background thread."""
    start_http_server(settings.port, addr=settings.host, registry=metrics.registry)
