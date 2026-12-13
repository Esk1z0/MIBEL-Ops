"""Core data model of the ingestor: observations, windows and requests.

Plain dataclasses with ``__slots__`` (no pandas, no pydantic) keep memory and start-up time low on
a Raspberry Pi (NFR-02, ADR-05).

The wire contract (``mibel.observations/1``, ``mibel.dlq/1``) lives in ``mibel_common.contracts.wire``,
shared with the manager that decodes it (A-32). ``Nature`` and ``CaptureMode`` are defined there and
re-exported here, so the rest of the ingestor keeps importing them from ``model``.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from typing import Any
from zoneinfo import ZoneInfo

# re-exported (explicit "as") so the rest of the ingestor keeps importing them from model (A-32)
from mibel_common.contracts.wire import CaptureMode as CaptureMode
from mibel_common.contracts.wire import Nature as Nature


# ##################################################################################################
# #######################################     CONSTANTS     ########################################
# ##################################################################################################


UTC = timezone.utc


# ##################################################################################################
# #########################################     TYPES     ##########################################
# ##################################################################################################


class ContractError(ValueError):
    """The payload does not have the structure its source contract expects (DG-E01)."""


class NotAvailable(Exception):
    """The requested resource is not published yet (e.g. OMIE file for tomorrow). Not a failure."""


@dataclass(frozen=True, slots=True)
class Window:
    """Half-open time interval ``[start, end)`` in UTC, tagged with how it is captured."""

    start: datetime
    end: datetime
    mode: CaptureMode = CaptureMode.LIVE

    @property
    def is_live(self) -> bool:
        """Whether the window belongs to real-time capture (not to a backfill)."""
        return self.mode is CaptureMode.LIVE

    def local_days(self, local_timezone: ZoneInfo) -> list[date]:
        """List the local calendar days touched by the window (for day-based files such as OMIE)."""
        first_day = self.start.astimezone(local_timezone).date()
        last_moment = self.end - timedelta(microseconds=1)
        last_day = last_moment.astimezone(local_timezone).date()
        day_count = (last_day - first_day).days + 1
        return [first_day + timedelta(days=i) for i in range(day_count)]


@dataclass(frozen=True, slots=True)
class Request:
    """One download.

    ``secret`` hides the URL and parameters everywhere, because they may carry a token (AGENTS.md §3).
    ``meta`` is non-secret context for the parser and for the lineage.
    """

    url: str
    params: dict[str, Any] = field(default_factory=dict)
    headers: dict[str, str] = field(default_factory=dict)
    secret: bool = False
    meta: dict[str, Any] = field(default_factory=dict)


@dataclass(slots=True)
class Observation:
    """One value of one variable at one node for one period.

    ``event_time`` is the start of the period the value refers to (aware, UTC). ``available_at`` is
    set by the connector only when the source states it; otherwise the pipeline fills it.
    """

    variable: str
    node: str
    event_time: datetime
    value: float
    unit: str
    available_at: datetime | None = None


@dataclass(frozen=True, slots=True)
class Rejection:
    """An observation blocked by the edge gates, with the first rule that blocked it."""

    observation: Observation
    rule: str


@dataclass(frozen=True, slots=True)
class OutgoingMessage:
    """A serialized message waiting for delivery to a sink (Kafka topic, key and payload)."""

    topic: str
    key: str
    payload: bytes


@dataclass(slots=True)
class ParseResult:
    """Observations produced by a parser plus the lineage steps applied to them.

    ``steps`` maps a transformation name (e.g. ``A03_forward_fill``) to how many rows it affected.
    """

    observations: list[Observation] = field(default_factory=list)
    steps: dict[str, int] = field(default_factory=dict)

    def add(self, observation: Observation) -> None:
        """Append one observation."""
        self.observations.append(observation)

    def count_step(self, name: str, count: int = 1) -> None:
        """Add ``count`` rows to the lineage step ``name`` (zero counts are not recorded)."""
        if count:
            self.steps[name] = self.steps.get(name, 0) + count

    def extend(self, other: ParseResult) -> None:
        """Merge the observations and steps of another result into this one."""
        self.observations.extend(other.observations)
        for name, count in other.steps.items():
            self.count_step(name, count)


# ##################################################################################################
# #######################################     PUBLIC API     #######################################
# ##################################################################################################


def utc_now() -> datetime:
    """Return the current time as an aware UTC datetime."""
    return datetime.now(UTC)


def to_iso(moment: datetime) -> str:
    """Format a datetime as compact ISO-8601 in UTC with a trailing Z (seconds precision)."""
    return moment.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_iso(text: str) -> datetime:
    """Parse an ISO-8601 timestamp that must carry a timezone, returning it in UTC.

    Raises:
        ContractError: the text is not a timestamp, or it has no timezone, so its meaning would be
            ambiguous. Timestamps come from source payloads, so both break the source contract (DG-E01).
    """
    try:
        moment = datetime.fromisoformat(str(text).replace("Z", "+00:00"))
    except ValueError:
        raise ContractError(f"invalid timestamp: {text!r}") from None
    if moment.tzinfo is None:
        raise ContractError(f"timestamp without timezone: {text!r}")
    return moment.astimezone(UTC)
