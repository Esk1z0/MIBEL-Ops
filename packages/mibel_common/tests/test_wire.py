"""Wire contracts: byte-identical encoding (golden files from the ingestor) and strict decoding."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pytest

from mibel_common.contracts.wire import (
    BatchMessage,
    CaptureMode,
    ContractError,
    DlqMessage,
    DlqSample,
    Nature,
    decode_message,
    encode_batch,
    encode_dlq,
    make_row,
    observation_id,
)


UTC = timezone.utc
FIXTURES = Path(__file__).parent / "fixtures"
CREATED_AT = datetime(2026, 12, 1, 10, 20, 5, tzinfo=UTC)
SOURCE = "synthetic"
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


def _golden(name: str) -> bytes:
    """Return a message produced by the ingestor's encoder before it moved here (trailing newline removed)."""
    return (FIXTURES / name).read_bytes().rstrip(b"\n")


def _rows() -> list[Any]:
    """Return the three synthetic rows of the golden batch."""
    return [
        make_row(SOURCE, "demand", "ES", _at(1, 10, 0), _at(1, 10, 20), 25000.5, "MW"),
        make_row(SOURCE, "price_day_ahead", "ES", _at(2, 0, 0), _at(1, 12, 10), 85.0, "EUR/MWh"),
        make_row(SOURCE, "temperature", "Sevilla", _at(1, 10, 0), _at(1, 9, 0), -1.25, "°C"),
    ]


def _samples() -> list[DlqSample]:
    """Return the same observations as DLQ samples (twice, so the encoder must cut them to three)."""
    samples = [DlqSample(row.variable, row.node, row.event_time, row.value, row.unit) for row in _rows()]
    return samples + samples


def _at(day: int, hour: int, minute: int) -> datetime:
    """Return a UTC time in December 2026."""
    return datetime(2026, 12, day, hour, minute, tzinfo=UTC)


def _golden_document(name: str) -> dict[str, Any]:
    """Return a golden message as a mutable JSON document, to break it in one place."""
    document: dict[str, Any] = json.loads(_golden(name))
    return document


def _decode(document: dict[str, Any]) -> BatchMessage | DlqMessage:
    """Encode a document as JSON and decode it."""
    return decode_message(json.dumps(document).encode())


# ##################################################################################################
# ######################################     ENCODING     ##########################################
# ##################################################################################################


def test_batch_encoding_is_byte_identical_to_the_ingestor() -> None:
    encoded = encode_batch(
        source=SOURCE,
        dataset="mixed",
        nature=Nature.OBSERVATION,
        mode=CaptureMode.LIVE,
        ingestor="test-ingestor",
        rows=_rows(),
        lineage=LINEAGE,
        created_at=CREATED_AT,
    )
    assert encoded == _golden("observations_v1.json")


def test_empty_batch_encoding_is_byte_identical_to_the_ingestor() -> None:
    encoded = encode_batch(
        source=SOURCE,
        dataset="empty",
        nature=Nature.FORECAST,
        mode=CaptureMode.BACKFILL,
        ingestor="test-ingestor",
        rows=[],
        lineage={},
        created_at=CREATED_AT,
    )
    assert encoded == _golden("observations_v1_empty.json")


def test_dlq_encoding_is_byte_identical_to_the_ingestor() -> None:
    encoded = encode_dlq(
        source=SOURCE,
        dataset="mixed",
        ingestor="test-ingestor",
        rule="DG-E05",
        reason="value out of range",
        samples=_samples(),
        count=6,
        created_at=CREATED_AT,
    )
    assert encoded == _golden("dlq_v1.json")


def test_the_id_depends_on_available_at() -> None:
    first = observation_id(SOURCE, "demand", "ES", _at(1, 10, 0), _at(1, 10, 20))
    revised = observation_id(SOURCE, "demand", "ES", _at(1, 10, 0), _at(1, 11, 20))
    assert len(first) == 16
    assert first != revised


# ##################################################################################################
# ######################################     DECODING     ##########################################
# ##################################################################################################


def test_a_batch_decodes_to_what_was_encoded() -> None:
    message = decode_message(_golden("observations_v1.json"))
    assert isinstance(message, BatchMessage)
    assert message.rows == _rows()
    assert message.lineage == LINEAGE
    assert (message.nature, message.mode, message.created_at) == (Nature.OBSERVATION, CaptureMode.LIVE, CREATED_AT)


def test_a_dlq_message_decodes_to_what_was_encoded() -> None:
    message = decode_message(_golden("dlq_v1.json"))
    assert isinstance(message, DlqMessage)
    assert message.samples == _samples()[:3]
    assert (message.rule, message.count) == ("DG-E05", 6)


def test_an_integer_value_is_accepted_as_a_number() -> None:
    document = _golden_document("observations_v1.json")
    document["rows"][1][5] = 85
    message = _decode(document)
    assert isinstance(message, BatchMessage)
    assert message.rows[1].value == 85.0


@pytest.mark.parametrize(
    ("value", "reason"),
    [
        (b"\xff\xfe", "not UTF-8"),
        (b"{not json", "not JSON"),
        (b"[1, 2]", "not a JSON object"),
        (b'{"contract": "mibel.other/9"}', "unknown contract"),
        (b'{"contract": "mibel.dlq/1", "count": NaN}', "non-finite"),
    ],
)
def test_unreadable_messages_are_refused(value: bytes, reason: str) -> None:
    with pytest.raises(ContractError, match=reason):
        decode_message(value)


@pytest.mark.parametrize(
    ("path", "bad_value", "reason"),
    [
        (("batch_id",), "", "batch_id must be a non-empty string"),
        (("source",), 7, "source must be a non-empty string"),
        (("nature",), "guess", "nature must be one of"),
        (("mode",), None, "mode must be one of"),
        (("created_at",), "2026-12-01T10:20:05", "created_at has no timezone"),
        (("lineage",), [], "lineage must be a JSON object"),
        (("fields",), ["id"], "fields must be"),
        (("rows",), {}, "rows must be a list"),
        (("rows", 2), ["too", "short"], r"rows\[2\] must be a list of 7 values"),
        (("rows", 1, 5), True, r"rows\[1\].value must be a number"),
        (("rows", 0, 4), "yesterday", r"rows\[0\].available_at is not an ISO-8601 timestamp"),
        (("rows", 0, 0), "0000000000000000", r"rows\[0\].id does not match"),
    ],
)
def test_one_bad_field_rejects_the_whole_batch(path: tuple[Any, ...], bad_value: Any, reason: str) -> None:
    document = _golden_document("observations_v1.json")
    _set(document, path, bad_value)
    with pytest.raises(ContractError, match=reason):
        _decode(document)


@pytest.mark.parametrize(
    ("path", "bad_value", "reason"),
    [
        (("rule",), "", "rule must be a non-empty string"),
        (("count",), -1, "count must be a non-negative integer"),
        (("count",), True, "count must be a non-negative integer"),
        (("samples",), [["a", "b", "2026-12-01T10:00:00Z", 1, "u"]] * 4, "at most 3"),
        (("samples", 0, 3), "high", r"samples\[0\].value must be a number"),
    ],
)
def test_one_bad_field_rejects_the_dlq_message(path: tuple[Any, ...], bad_value: Any, reason: str) -> None:
    document = _golden_document("dlq_v1.json")
    _set(document, path, bad_value)
    with pytest.raises(ContractError, match=reason):
        _decode(document)


def _set(document: Any, path: tuple[Any, ...], value: Any) -> None:
    """Replace the value at ``path`` (keys and list indexes) inside a JSON document."""
    target = document
    for step in path[:-1]:
        target = target[step]
    target[path[-1]] = value
