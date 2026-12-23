"""Main loop: polls the GBFS feed and publishes to Redpanda."""

from __future__ import annotations

import logging
import signal
import threading
import time

import requests

from .config import Settings
from .events import ChangeTracker, heartbeat
from .gbfs import GBFSClient, GBFSError
from .kafka_sink import KafkaSink
from .pipeline import publish_station_information, publish_station_status

log = logging.getLogger("ecobici_producer")
stop = threading.Event()


def _handle_signal(signum, _frame) -> None:
    log.info("Signal %s received, shutting down...", signal.Signals(signum).name)
    stop.set()


def run(settings: Settings) -> None:
    client = GBFSClient(settings.gbfs_discovery_url, settings.gbfs_language)
    sink = KafkaSink(settings.kafka_bootstrap_servers)
    tracker = ChangeTracker()
    last_info_refresh = 0.0

    client.discover()

    while not stop.is_set():
        started = time.monotonic()
        wait = settings.poll_interval_seconds
        try:
            if started - last_info_refresh >= settings.station_info_refresh_seconds:
                info = client.fetch("station_information")
                s = publish_station_information(
                    info, sink, settings.topic_station_information, settings.topic_dlq
                )
                last_info_refresh = started
                log.info("station_information: %d published, %d invalid",
                         s.published, s.invalid)

            status = client.fetch("station_status")
            sink.poll()  # apply delivery results before deciding what is new
            s = publish_station_status(
                status, sink, tracker,
                settings.topic_station_status, settings.topic_dlq,
                settings.publish_only_changes,
            )
            lag = int(time.time()) - status.last_updated
            log.info(
                "station_status: %d received, %d published, %d unchanged, %d invalid "
                "| feed age %ds | delivered %d, failed %d",
                s.received, s.published, s.skipped_unchanged, s.invalid,
                lag, sink.delivered, sink.failed,
            )
            sink.send(settings.topic_heartbeat, "producer", heartbeat(
                status="ok", received=s.received, published=s.published,
                skipped_unchanged=s.skipped_unchanged, invalid=s.invalid,
                feed_last_updated=status.last_updated,
            ))
            # Respect the feed's ttl: there is no point in polling before it changes
            wait = max(settings.poll_interval_seconds, status.ttl)

        except (requests.RequestException, GBFSError, ValueError) as exc:
            log.warning("GBFS request failed (%s); retrying in the next cycle", exc)
            sink.send(settings.topic_heartbeat, "producer",
                      heartbeat(status="error", error=f"{type(exc).__name__}: {exc}"[:500]))
            if isinstance(exc, GBFSError):
                client.reset()  # force rediscovery in case the URLs changed

        elapsed = time.monotonic() - started
        stop.wait(max(0.0, wait - elapsed))

    pending = sink.flush()
    log.info("Producer stopped. Undelivered messages: %d", pending)


def main() -> None:
    settings = Settings.from_env()
    logging.basicConfig(
        level=settings.log_level,
        format="%(asctime)s %(levelname)s %(name)s | %(message)s",
    )
    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)
    log.info("Starting producer against %s", settings.kafka_bootstrap_servers)
    run(settings)


if __name__ == "__main__":
    main()
