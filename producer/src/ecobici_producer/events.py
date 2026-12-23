"""GBFS record validation and the envelope sent to Kafka."""

from __future__ import annotations

import time
import uuid
from dataclasses import dataclass, field
from typing import Any

SCHEMA_VERSION = 1
SOURCE = "ecobici-gbfs"

STATUS_REQUIRED = ("station_id", "num_bikes_available", "num_docks_available", "last_reported")
INFO_REQUIRED = ("station_id", "name", "lat", "lon")


@dataclass
class ValidationResult:
    ok: bool
    errors: list[str] = field(default_factory=list)


def validate_status(s: dict[str, Any]) -> ValidationResult:
    errors = [f"missing {k}" for k in STATUS_REQUIRED if k not in s]
    for k in ("num_bikes_available", "num_docks_available", "num_bikes_disabled",
              "num_docks_disabled", "num_ebikes_available"):
        v = s.get(k)
        if v is not None and (not isinstance(v, int) or isinstance(v, bool) or v < 0):
            errors.append(f"invalid {k}: {v!r}")
    lr = s.get("last_reported")
    if lr is not None and (not isinstance(lr, (int, float)) or lr <= 0):
        errors.append(f"invalid last_reported: {lr!r}")
    return ValidationResult(ok=not errors, errors=errors)


def validate_information(s: dict[str, Any]) -> ValidationResult:
    errors = [f"missing {k}" for k in INFO_REQUIRED if k not in s]
    lat, lon = s.get("lat"), s.get("lon")
    if isinstance(lat, (int, float)) and not -90 <= lat <= 90:
        errors.append(f"lat out of range: {lat}")
    if isinstance(lon, (int, float)) and not -180 <= lon <= 180:
        errors.append(f"lon out of range: {lon}")
    cap = s.get("capacity")
    if cap is not None and (not isinstance(cap, int) or cap < 0):
        errors.append(f"invalid capacity: {cap!r}")
    return ValidationResult(ok=not errors, errors=errors)


def envelope(event_type: str, payload: dict[str, Any], feed_last_updated: int) -> dict[str, Any]:
    """Common metadata. event_time = when it happened; ingested_at = when we saw it."""
    event_time = payload.get("last_reported") or feed_last_updated
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": event_type,
        "schema_version": SCHEMA_VERSION,
        "source": SOURCE,
        "event_time": int(event_time),
        "feed_last_updated": int(feed_last_updated),
        "ingested_at": int(time.time() * 1000),
        "payload": payload,
    }


def dlq_record(origin: str, raw: Any, errors: list[str]) -> dict[str, Any]:
    return {
        "event_id": str(uuid.uuid4()),
        "origin": origin,
        "errors": errors,
        "raw": raw,
        "ingested_at": int(time.time() * 1000),
    }


def heartbeat(
    *,
    status: str,
    received: int = 0,
    published: int = 0,
    skipped_unchanged: int = 0,
    invalid: int = 0,
    feed_last_updated: int | None = None,
    error: str | None = None,
) -> dict[str, Any]:
    """One heartbeat per cycle. Tells "nothing changed" apart from "the producer was not running"."""
    now = time.time()
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": "heartbeat",
        "schema_version": SCHEMA_VERSION,
        "source": SOURCE,
        "ts": int(now * 1000),
        "status": status,  # "ok" | "error"
        "received": received,
        "published": published,
        "skipped_unchanged": skipped_unchanged,
        "invalid": invalid,
        "feed_last_updated": feed_last_updated,
        "feed_age_s": (int(now) - feed_last_updated) if feed_last_updated else None,
        "error": error,
    }


class ChangeTracker:
    """Remembers the latest last_reported per station to avoid sending duplicates.

    A change only counts as seen once Kafka confirms it. While a message is in
    flight it is pending (not sent again); if delivery fails it is released, so
    the next polling cycle retries with the station's latest state.
    """

    def __init__(self) -> None:
        self._delivered: dict[str, int] = {}
        self._pending: dict[str, int] = {}

    def is_new(self, station_id: str, last_reported: int) -> bool:
        known = max(self._delivered.get(station_id, 0), self._pending.get(station_id, 0))
        return last_reported > known

    def mark_pending(self, station_id: str, last_reported: int) -> None:
        self._pending[station_id] = last_reported

    def resolve(self, station_id: str, last_reported: int, delivered: bool) -> None:
        """Called with the delivery result of one message."""
        if delivered:
            self._delivered[station_id] = max(self._delivered.get(station_id, 0), last_reported)
        # A newer change may already be in flight: only clear the pending mark of this one
        if self._pending.get(station_id) == last_reported:
            del self._pending[station_id]

    def __len__(self) -> int:
        return len(self._delivered)
