"""Consumer metrics: what each record method counts, and the /metrics endpoint."""

from __future__ import annotations

import socket
import urllib.request

from mibel_manager.consumer.metrics import ConsumerMetrics, start_metrics_server
from mibel_manager.settings import MetricsSettings
from mibel_manager.storage.writer import BatchResult


def _value(metrics: ConsumerMetrics, name: str, labels: dict[str, str] | None = None) -> float | None:
    """Return the current value of one sample of the consumer's registry."""
    return metrics.registry.get_sample_value(name, labels or {})


def _free_port() -> int:
    """Return a TCP port that is free on the loopback interface right now."""
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port: int = probe.getsockname()[1]
        return port


def test_a_batch_counts_the_message_and_its_rows() -> None:
    metrics = ConsumerMetrics()
    metrics.record_batch("esios", BatchResult(is_new_batch=True, stored_rows=3, duplicate_rows=2))
    assert _value(metrics, "mibel_consumer_messages_total", {"kind": "batch"}) == 1
    assert _value(metrics, "mibel_consumer_observation_rows_total", {"source": "esios", "outcome": "stored"}) == 3
    assert _value(metrics, "mibel_consumer_observation_rows_total", {"source": "esios", "outcome": "duplicate"}) == 2


def test_dlq_rejected_and_database_errors_are_counted() -> None:
    metrics = ConsumerMetrics()
    metrics.record_dlq()
    metrics.record_rejected("mibel.raw.omie")
    metrics.record_database_error()
    assert _value(metrics, "mibel_consumer_messages_total", {"kind": "dlq"}) == 1
    assert _value(metrics, "mibel_consumer_rejected_messages_total", {"topic": "mibel.raw.omie"}) == 1
    assert _value(metrics, "mibel_consumer_database_errors_total") == 1


def test_lag_and_last_commit_are_gauges() -> None:
    metrics = ConsumerMetrics()
    metrics.set_lag("mibel.raw.omie", 0, 7)
    metrics.set_lag("mibel.raw.omie", 0, 2)
    metrics.record_commit(1_765_000_000.0)
    assert _value(metrics, "mibel_consumer_lag_messages", {"topic": "mibel.raw.omie", "partition": "0"}) == 2
    assert _value(metrics, "mibel_consumer_last_commit_timestamp_seconds") == 1_765_000_000.0


def test_each_instance_has_its_own_registry() -> None:
    first = ConsumerMetrics()
    ConsumerMetrics().record_dlq()
    assert _value(first, "mibel_consumer_messages_total", {"kind": "dlq"}) is None


def test_the_endpoint_serves_the_metrics() -> None:
    metrics = ConsumerMetrics()
    metrics.record_dlq()
    port = _free_port()
    start_metrics_server(MetricsSettings("127.0.0.1", port), metrics)
    with urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics", timeout=5) as response:
        body = response.read().decode()
    assert 'mibel_consumer_messages_total{kind="dlq"} 1.0' in body
