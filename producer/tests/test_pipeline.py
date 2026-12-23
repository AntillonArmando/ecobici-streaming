import json
from pathlib import Path

import pytest

from ecobici_producer.events import ChangeTracker, validate_status
from ecobici_producer.gbfs import FeedResponse, GBFSError, resolve_feeds
from ecobici_producer.pipeline import publish_station_information, publish_station_status

FIX = Path(__file__).parent / "fixtures"


def load(name: str) -> dict:
    return json.loads((FIX / name).read_text(encoding="utf-8"))


def as_feed(name: str, raw: dict) -> FeedResponse:
    return FeedResponse(name=name, last_updated=raw["last_updated"], ttl=raw["ttl"], data=raw["data"])


class FakeSink:
    def __init__(self):
        self.messages: list[tuple[str, str | None, dict]] = []

    def send(self, topic, key, value):
        self.messages.append((topic, key, value))

    def on(self, topic):
        return [m for m in self.messages if m[0] == topic]


# --- discovery -------------------------------------------------------------

def test_resolve_feeds_uses_requested_language():
    feeds = resolve_feeds(load("gbfs.json"), "es")
    assert feeds["station_status"].endswith("/es/station_status.json")
    assert "station_information" in feeds


def test_resolve_feeds_falls_back_to_first_language():
    feeds = resolve_feeds(load("gbfs.json"), "fr")
    assert feeds["station_status"].endswith("/es/station_status.json")


def test_resolve_feeds_gbfs_v3():
    v3 = {"data": {"feeds": [{"name": "station_status", "url": "https://x/ss"}]}}
    assert resolve_feeds(v3, "es") == {"station_status": "https://x/ss"}


def test_resolve_feeds_empty_fails():
    with pytest.raises(GBFSError):
        resolve_feeds({"data": {}}, "es")


# --- station_status --------------------------------------------------------

def test_status_publishes_valid_and_sends_invalid_to_dlq():
    sink = FakeSink()
    stats = publish_station_status(
        as_feed("station_status", load("station_status.json")),
        sink, ChangeTracker(), "status", "dlq",
    )
    assert (stats.received, stats.published, stats.invalid) == (4, 2, 2)
    assert [k for _, k, _ in sink.on("status")] == ["1", "2"]
    errors = [e for _, _, v in sink.on("dlq") for e in v["errors"]]
    assert any("invalid num_bikes_available" in e for e in errors)
    assert any("missing num_bikes_available" in e for e in errors)


def test_status_envelope_has_metadata():
    sink = FakeSink()
    publish_station_status(
        as_feed("station_status", load("station_status.json")),
        sink, ChangeTracker(), "status", "dlq",
    )
    _, key, ev = sink.on("status")[0]
    assert ev["event_type"] == "station_status"
    assert ev["event_time"] == 1766206790  # comes from last_reported
    assert ev["feed_last_updated"] == 1766206800
    assert ev["payload"]["station_id"] == key


def test_status_does_not_resend_unchanged():
    feed = as_feed("station_status", load("station_status.json"))
    tracker, sink = ChangeTracker(), FakeSink()
    publish_station_status(feed, sink, tracker, "status", "dlq")
    stats = publish_station_status(feed, sink, tracker, "status", "dlq")
    assert stats.published == 0
    assert stats.skipped_unchanged == 2


def test_status_without_dedup_resends_everything():
    feed = as_feed("station_status", load("station_status.json"))
    tracker, sink = ChangeTracker(), FakeSink()
    publish_station_status(feed, sink, tracker, "status", "dlq", only_changes=False)
    stats = publish_station_status(feed, sink, tracker, "status", "dlq", only_changes=False)
    assert stats.published == 2


def test_validate_status_rejects_bool_as_integer():
    s = {"station_id": "9", "num_bikes_available": True, "num_docks_available": 1,
         "last_reported": 1766206790}
    assert not validate_status(s).ok


# --- station_information ---------------------------------------------------

def test_information_validates_coordinates():
    sink = FakeSink()
    stats = publish_station_information(
        as_feed("station_information", load("station_information.json")), sink, "info", "dlq"
    )
    assert (stats.published, stats.invalid) == (2, 1)
    assert "lat out of range" in sink.on("dlq")[0][2]["errors"][0]


# --- heartbeat ---------------------------------------------------------------

def test_heartbeat_ok_computes_feed_age():
    import time

    from ecobici_producer.events import heartbeat

    hb = heartbeat(status="ok", received=677, published=3, skipped_unchanged=674,
                   feed_last_updated=int(time.time()) - 12)
    assert hb["event_type"] == "heartbeat" and hb["status"] == "ok"
    assert 11 <= hb["feed_age_s"] <= 13
    assert hb["received"] == 677 and hb["error"] is None


def test_heartbeat_error_without_feed():
    from ecobici_producer.events import heartbeat

    hb = heartbeat(status="error", error="ConnectionError: timeout")
    assert hb["status"] == "error" and hb["feed_age_s"] is None
    assert "timeout" in hb["error"]
