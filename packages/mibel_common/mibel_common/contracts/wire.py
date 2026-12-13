"""Wire contracts between the ingestor and the manager: ``mibel.observations/1`` and ``mibel.dlq/1``.

One module encodes (ingestor) and decodes (manager consumer), so both sides cannot drift apart. The
encoding is byte-identical to the one the ingestor used before it moved here (A-32), so the message ids
and batch ids already in Kafka and in the outbox keep their meaning.

    ingestor                                   manager consumer
    make_row(...) ─► encode_batch(...) ─► Kafka ─► decode_message(bytes) ─► BatchMessage
    DlqSample(...) ─► encode_dlq(...)  ─► Kafka ─► decode_message(bytes) ─► DlqMessage
                                                    └─ ContractError(reason) if it breaks the contract

Messages (compact JSON, UTF-8)::

    mibel.observations/1  {"contract", "batch_id", "ingestor", "source", "dataset", "nature", "mode",
                           "created_at", "lineage": {...}, "fields": ROW_FIELDS, "rows": [[...], ...]}
    mibel.dlq/1           {"contract", "ingestor", "source", "dataset", "rule", "reason", "count",
                           "samples": [[variable, node, event_time, value, unit], ...≤3], "created_at"}

Standard library only: this module runs on the Raspberry Pi too (NFR-02).

References: ADR-05 §5.3, A-32 in docs/06_technical_decisions.md · docs/03_diagrams.md §4.1, §4.2, §5.
"""

from __future__ import annotations

import hashlib
import json
import math
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
from enum import Enum
from typing import Any, TypeVar


# ##################################################################################################
# #######################################     CONSTANTS     ########################################
# ##################################################################################################


OBSERVATIONS_CONTRACT = "mibel.observations/1"
DLQ_CONTRACT = "mibel.dlq/1"
ROW_FIELDS = ("id", "variable", "node", "event_time", "available_at", "value", "unit")
SAMPLE_FIELD_COUNT = 5
DLQ_MAX_SAMPLES = 3
ID_LENGTH = 16

UTC = timezone.utc
WIRE_TIME_FORMAT = "%Y-%m-%dT%H:%M:%SZ"
BATCH_TEXT_FIELDS = ("batch_id", "ingestor", "source", "dataset")
DLQ_TEXT_FIELDS = ("ingestor", "source", "dataset", "rule", "reason")

# ##################################################################################################
# #########################################     TYPES     ##########################################
# ##################################################################################################


WireEnum = TypeVar("WireEnum", bound=Enum)


class ContractError(ValueError):
    """A message does not follow its wire contract; the text says which part and why."""


class Nature(str, Enum):
    """What a dataset represents. Some edge gates apply only to measured observations."""

    OBSERVATION = "observation"
    FORECAST = "forecast"
    MARKET = "market"


class CaptureMode(str, Enum):
    """How a batch was captured. The pipeline is identical; only the window and this tag change."""

    LIVE = "live"
    BACKFILL = "backfill"


@dataclass(frozen=True)
class ObservationRow:
    """One row of a ``mibel.observations/1`` batch, in ``ROW_FIELDS`` order."""

    id: str
    variable: str
    node: str
    event_time: datetime
    available_at: datetime
    value: float
    unit: str


@dataclass(frozen=True)
class DlqSample:
    """Short form of a rejected observation, carried as an example in a DLQ message."""

    variable: str
    node: str
    event_time: datetime
    value: float
    unit: str


@dataclass(frozen=True)
class BatchMessage:
    """A decoded ``mibel.observations/1`` message: one batch with its lineage and rows."""

    batch_id: str
    ingestor: str
    source: str
    dataset: str
    nature: Nature
    mode: CaptureMode
    created_at: datetime
    lineage: dict[str, Any]
    rows: list[ObservationRow]


@dataclass(frozen=True)
class DlqMessage:
    """A decoded ``mibel.dlq/1`` message: why ``count`` observations were rejected, with samples."""

    ingestor: str
    source: str
    dataset: str
    rule: str
    reason: str
    count: int
    samples: list[DlqSample]
    created_at: datetime


# ##################################################################################################
# ####################################     PUBLIC API: IDS     #####################################
# ##################################################################################################


def observation_id(source: str, variable: str, node: str, event_time: datetime, available_at: datetime) -> str:
    """Return the deterministic idempotency key of an observation (FR-05).

    ``available_at`` is part of the key so that forecast vintages and revisions of the same period are
    distinct rows (DG-G01 key).
    """
    key = "|".join((source, variable, node, format_time(event_time), format_time(available_at)))
    return _short_hash(key)


def make_row(
    source: str,
    variable: str,
    node: str,
    event_time: datetime,
    available_at: datetime,
    value: float,
    unit: str,
) -> ObservationRow:
    """Build a row with its id computed from the other fields."""
    return ObservationRow(
        id=observation_id(source, variable, node, event_time, available_at),
        variable=variable,
        node=node,
        event_time=event_time,
        available_at=available_at,
        value=value,
        unit=unit,
    )


def format_time(moment: datetime) -> str:
    """Format a datetime as on the wire: ISO-8601 in UTC, seconds precision, trailing ``Z``."""
    return moment.astimezone(UTC).strftime(WIRE_TIME_FORMAT)


# ##################################################################################################
# #################################     PUBLIC API: ENCODING     ###################################
# ##################################################################################################


def encode_batch(
    *,
    source: str,
    dataset: str,
    nature: Nature,
    mode: CaptureMode,
    ingestor: str,
    rows: Sequence[ObservationRow],
    lineage: dict[str, Any],
    created_at: datetime,
) -> bytes:
    """Serialize a batch of rows as a ``mibel.observations/1`` message.

    The ``batch_id`` hashes source, dataset, ingestor, creation time and the first row id, so the same
    batch sent twice (outbox retry) keeps its id and the manager stores it once.
    """
    first_id = rows[0].id if rows else ""
    batch_key = f"{source}|{dataset}|{ingestor}|{format_time(created_at)}|{first_id}"
    return _to_json_bytes(
        {
            "contract": OBSERVATIONS_CONTRACT,
            "batch_id": _short_hash(batch_key),
            "ingestor": ingestor,
            "source": source,
            "dataset": dataset,
            "nature": nature.value,
            "mode": mode.value,
            "created_at": format_time(created_at),
            "lineage": lineage,
            "fields": list(ROW_FIELDS),
            "rows": [_row_to_list(row) for row in rows],
        }
    )


def encode_dlq(
    *,
    source: str,
    dataset: str,
    ingestor: str,
    rule: str,
    reason: str,
    samples: Sequence[DlqSample],
    count: int,
    created_at: datetime,
) -> bytes:
    """Serialize a ``mibel.dlq/1`` message; only the first ``DLQ_MAX_SAMPLES`` samples are kept."""
    return _to_json_bytes(
        {
            "contract": DLQ_CONTRACT,
            "ingestor": ingestor,
            "source": source,
            "dataset": dataset,
            "rule": rule,
            "reason": reason,
            "count": count,
            "samples": [_sample_to_list(sample) for sample in samples[:DLQ_MAX_SAMPLES]],
            "created_at": format_time(created_at),
        }
    )


# ##################################################################################################
# #################################     PUBLIC API: DECODING     ###################################
# ##################################################################################################


def decode_message(value: bytes) -> BatchMessage | DlqMessage:
    """Decode a Kafka message value into the message its ``contract`` field names.

    Every field is checked: one bad row rejects the whole message (A-32), because storing part of a
    batch would break its lineage. Each row id is recomputed: a wrong id would defeat deduplication.

    Raises:
        ContractError: not UTF-8 JSON, unknown contract, or any field missing or of the wrong type.
    """
    document = _parse_json(value)
    contract = document.get("contract")
    if contract == OBSERVATIONS_CONTRACT:
        return _decode_batch(document)
    if contract == DLQ_CONTRACT:
        return _decode_dlq(document)
    raise ContractError(f"unknown contract {contract!r}")


# ##################################################################################################
# ##############################     PRIVATE HELPERS: ENCODING     #################################
# ##################################################################################################


def _short_hash(text: str) -> str:
    """Return the first ``ID_LENGTH`` hex characters of the SHA-1 of ``text`` (an id, not security)."""
    return hashlib.sha1(text.encode()).hexdigest()[:ID_LENGTH]


def _to_json_bytes(payload: dict[str, Any]) -> bytes:
    """Serialize as compact UTF-8 JSON; NaN and infinity are refused."""
    return json.dumps(payload, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode()


def _row_to_list(row: ObservationRow) -> list[Any]:
    """Return a row as a compact list in ``ROW_FIELDS`` order."""
    return [
        row.id,
        row.variable,
        row.node,
        format_time(row.event_time),
        format_time(row.available_at),
        row.value,
        row.unit,
    ]


def _sample_to_list(sample: DlqSample) -> list[Any]:
    """Return a DLQ sample as ``[variable, node, event_time, value, unit]``."""
    return [sample.variable, sample.node, format_time(sample.event_time), sample.value, sample.unit]


# ##################################################################################################
# ##############################     PRIVATE HELPERS: DECODING     #################################
# ##################################################################################################


def _parse_json(value: bytes) -> dict[str, Any]:
    """Parse a message value as a JSON object, refusing NaN and infinity."""
    try:
        document = json.loads(value.decode("utf-8"), parse_constant=_refuse_constant)
    except UnicodeDecodeError:
        raise ContractError("message is not UTF-8") from None
    except json.JSONDecodeError as exc:
        raise ContractError(f"message is not JSON: {exc.msg} at position {exc.pos}") from None
    if not isinstance(document, dict):
        raise ContractError("message is not a JSON object")
    return document


def _refuse_constant(name: str) -> float:
    """Reject the non-standard JSON constants ``NaN``, ``Infinity`` and ``-Infinity``."""
    raise ContractError(f"non-finite number {name} is not allowed")


def _decode_batch(document: dict[str, Any]) -> BatchMessage:
    """Check and convert a ``mibel.observations/1`` document."""
    texts = {name: _text(document, name) for name in BATCH_TEXT_FIELDS}
    if document.get("fields") != list(ROW_FIELDS):
        raise ContractError(f"fields must be {list(ROW_FIELDS)}")
    lineage = document.get("lineage")
    if not isinstance(lineage, dict):
        raise ContractError("lineage must be a JSON object")
    raw_rows = document.get("rows")
    if not isinstance(raw_rows, list):
        raise ContractError("rows must be a list")
    source = texts["source"]
    rows = [_decode_row(source, raw_row, index) for index, raw_row in enumerate(raw_rows)]
    return BatchMessage(
        batch_id=texts["batch_id"],
        ingestor=texts["ingestor"],
        source=source,
        dataset=texts["dataset"],
        nature=_enum(Nature, document, "nature"),
        mode=_enum(CaptureMode, document, "mode"),
        created_at=_time(document.get("created_at"), "created_at"),
        lineage=lineage,
        rows=rows,
    )


def _decode_row(source: str, raw_row: Any, index: int) -> ObservationRow:
    """Check and convert one row; the error names the row index."""
    where = f"rows[{index}]"
    if not isinstance(raw_row, list) or len(raw_row) != len(ROW_FIELDS):
        raise ContractError(f"{where} must be a list of {len(ROW_FIELDS)} values")
    row = ObservationRow(
        id=_text_value(raw_row[0], f"{where}.id"),
        variable=_text_value(raw_row[1], f"{where}.variable"),
        node=_text_value(raw_row[2], f"{where}.node"),
        event_time=_time(raw_row[3], f"{where}.event_time"),
        available_at=_time(raw_row[4], f"{where}.available_at"),
        value=_number(raw_row[5], f"{where}.value"),
        unit=_text_value(raw_row[6], f"{where}.unit"),
    )
    expected_id = observation_id(source, row.variable, row.node, row.event_time, row.available_at)
    if row.id != expected_id:
        raise ContractError(f"{where}.id does not match its source, variable, node and times")
    return row


def _decode_dlq(document: dict[str, Any]) -> DlqMessage:
    """Check and convert a ``mibel.dlq/1`` document."""
    texts = {name: _text(document, name) for name in DLQ_TEXT_FIELDS}
    count = document.get("count")
    if not isinstance(count, int) or isinstance(count, bool) or count < 0:
        raise ContractError("count must be a non-negative integer")
    raw_samples = document.get("samples")
    if not isinstance(raw_samples, list) or len(raw_samples) > DLQ_MAX_SAMPLES:
        raise ContractError(f"samples must be a list of at most {DLQ_MAX_SAMPLES} entries")
    samples = [_decode_sample(raw_sample, index) for index, raw_sample in enumerate(raw_samples)]
    return DlqMessage(
        ingestor=texts["ingestor"],
        source=texts["source"],
        dataset=texts["dataset"],
        rule=texts["rule"],
        reason=texts["reason"],
        count=count,
        samples=samples,
        created_at=_time(document.get("created_at"), "created_at"),
    )


def _decode_sample(raw_sample: Any, index: int) -> DlqSample:
    """Check and convert one DLQ sample."""
    where = f"samples[{index}]"
    if not isinstance(raw_sample, list) or len(raw_sample) != SAMPLE_FIELD_COUNT:
        raise ContractError(f"{where} must be a list of {SAMPLE_FIELD_COUNT} values")
    return DlqSample(
        variable=_text_value(raw_sample[0], f"{where}.variable"),
        node=_text_value(raw_sample[1], f"{where}.node"),
        event_time=_time(raw_sample[2], f"{where}.event_time"),
        value=_number(raw_sample[3], f"{where}.value"),
        unit=_text_value(raw_sample[4], f"{where}.unit"),
    )


def _text(document: dict[str, Any], name: str) -> str:
    """Return a required, non-empty string field of the document."""
    return _text_value(document.get(name), name)


def _text_value(value: Any, where: str) -> str:
    """Return ``value`` if it is a non-empty string."""
    if not isinstance(value, str) or not value:
        raise ContractError(f"{where} must be a non-empty string")
    return value


def _number(value: Any, where: str) -> float:
    """Return ``value`` as a float if it is a JSON number (not a boolean)."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ContractError(f"{where} must be a number")
    number = float(value)
    if not math.isfinite(number):
        raise ContractError(f"{where} must be finite")
    return number


def _time(value: Any, where: str) -> datetime:
    """Return a wire timestamp as an aware UTC datetime; a timestamp without timezone is refused."""
    if not isinstance(value, str):
        raise ContractError(f"{where} must be an ISO-8601 timestamp")
    try:
        moment = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        raise ContractError(f"{where} is not an ISO-8601 timestamp: {value!r}") from None
    if moment.tzinfo is None:
        raise ContractError(f"{where} has no timezone: {value!r}")
    return moment.astimezone(UTC)


def _enum(enum_type: type[WireEnum], document: dict[str, Any], name: str) -> WireEnum:
    """Return the enum member named by a field, refusing unknown values."""
    raw = document.get(name)
    try:
        return enum_type(raw)
    except ValueError:
        allowed = ", ".join(str(member.value) for member in enum_type)
        raise ContractError(f"{name} must be one of: {allowed}") from None
