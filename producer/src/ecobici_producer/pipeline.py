"""Logic of one publishing cycle, kept apart from the loop so it can be tested."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from functools import partial
from typing import Any, Protocol

from .events import ChangeTracker, dlq_record, envelope, validate_information, validate_status
from .gbfs import FeedResponse


class Sink(Protocol):
    def send(self, topic: str, key: str | None, value: dict[str, Any],
             on_result: Callable[[bool], None] | None = None) -> None: ...


@dataclass
class CycleStats:
    received: int = 0
    published: int = 0
    skipped_unchanged: int = 0
    invalid: int = 0


def publish_station_status(
    feed: FeedResponse,
    sink: Sink,
    tracker: ChangeTracker,
    topic: str,
    dlq_topic: str,
    only_changes: bool = True,
) -> CycleStats:
    stats = CycleStats()
    for station in feed.data.get("stations", []):
        stats.received += 1
        result = validate_status(station)
        if not result.ok:
            stats.invalid += 1
            sink.send(dlq_topic, None, dlq_record("station_status", station, result.errors))
            continue

        sid = str(station["station_id"])
        last_reported = int(station["last_reported"])
        if only_changes and not tracker.is_new(sid, last_reported):
            stats.skipped_unchanged += 1
            continue

        tracker.mark_pending(sid, last_reported)
        sink.send(topic, sid, envelope("station_status", station, feed.last_updated),
                  on_result=partial(tracker.resolve, sid, last_reported))
        stats.published += 1
    return stats


def publish_station_information(
    feed: FeedResponse, sink: Sink, topic: str, dlq_topic: str
) -> CycleStats:
    stats = CycleStats()
    for station in feed.data.get("stations", []):
        stats.received += 1
        result = validate_information(station)
        if not result.ok:
            stats.invalid += 1
            sink.send(dlq_topic, None, dlq_record("station_information", station, result.errors))
            continue
        sid = str(station["station_id"])
        sink.send(topic, sid, envelope("station_information", station, feed.last_updated))
        stats.published += 1
    return stats
