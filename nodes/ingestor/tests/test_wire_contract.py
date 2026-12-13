"""Wire contract: the ingestor still sends the same bytes after moving to mibel_common (A-32)."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from mibel_common.contracts.wire import CaptureMode, Nature, encode_batch, encode_dlq

from mibel_ingestor.model import Observation
from mibel_ingestor.pipeline import _to_dlq_sample, _to_wire_row


UTC = timezone.utc
# golden messages produced by the ingestor's own encoder before the move (packages/mibel_common/tests)
FIXTURES = Path(__file__).resolve().parents[3] / "packages" / "mibel_common" / "tests" / "fixtures"
CREATED_AT = datetime(2026, 12, 1, 10, 20, 5, tzinfo=UTC)
LINEAGE: dict[str, Any] = {
    "connector": "synthetic@1",
    "ingestor_version": "0.1.0",
    "fetched_at": "2026-12-01T10:20:00Z",
    "window": ["2026-12-01T10:00:00Z", "2026-12-01T10:15:00Z"],
    "requests": [{"dataset": "demand"}],
    "not_available": 0,
    "steps": {"A03_forward_fill": 2},
    "available_at": "source",
    "gates": {"profile": "development"},
    "counts": {"parsed": 3, "unchanged": 0, "sent": 3, "rejected": 1},
    "chunk": 0,
}


def _at(day: int, hour: int, minute: int) -> datetime:
    """Return a UTC time in December 2026."""
    return datetime(2026, 12, day, hour, minute, tzinfo=UTC)


def _observations() -> list[Observation]:
    """Return the three synthetic observations of the golden messages."""
    return [
        Observation("demand", "ES", _at(1, 10, 0), 25000.5, "MW", _at(1, 10, 20)),
        Observation("price_day_ahead", "ES", _at(2, 0, 0), 85.0, "EUR/MWh", _at(1, 12, 10)),
        Observation("temperature", "Sevilla", _at(1, 10, 0), -1.25, "°C", _at(1, 9, 0)),
    ]


def _golden(name: str) -> bytes:
    """Return a golden message without its trailing newline."""
    return (FIXTURES / name).read_bytes().rstrip(b"\n")


def test_batches_keep_the_same_bytes() -> None:
    encoded = encode_batch(
        source="synthetic",
        dataset="mixed",
        nature=Nature.OBSERVATION,
        mode=CaptureMode.LIVE,
        ingestor="test-ingestor",
        rows=[_to_wire_row("synthetic", observation) for observation in _observations()],
        lineage=LINEAGE,
        created_at=CREATED_AT,
    )
    assert encoded == _golden("observations_v1.json")


def test_dlq_messages_keep_the_same_bytes() -> None:
    encoded = encode_dlq(
        source="synthetic",
        dataset="mixed",
        ingestor="test-ingestor",
        rule="DG-E05",
        reason="value out of range",
        samples=[_to_dlq_sample(observation) for observation in _observations() * 2],
        count=6,
        created_at=CREATED_AT,
    )
    assert encoded == _golden("dlq_v1.json")
