from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Paths:
    root: str

    def _p(self, *parts: str) -> str:
        return "/".join([self.root.rstrip("/"), *parts])

    # Tablas
    @property
    def bronze_events(self) -> str:
        return self._p("lake", "bronze", "events")

    @property
    def silver_status(self) -> str:
        return self._p("lake", "silver", "station_status")

    @property
    def silver_information(self) -> str:
        return self._p("lake", "silver", "station_information")

    @property
    def gold_current(self) -> str:
        return self._p("lake", "gold", "station_current")

    @property
    def gold_system_ts(self) -> str:
        return self._p("lake", "gold", "system_timeseries")

    @property
    def gold_activity_15m(self) -> str:
        return self._p("lake", "gold", "station_activity_15m")

    @property
    def gold_dq_results(self) -> str:
        return self._p("lake", "gold", "dq_results")

    @property
    def gold_dq_gaps(self) -> str:
        return self._p("lake", "gold", "dq_gaps")

    # Checkpoints de Structured Streaming
    def checkpoint(self, query: str) -> str:
        return self._p("checkpoints", query)


@dataclass(frozen=True)
class Settings:
    kafka_bootstrap_servers: str
    topic_station_status: str
    topic_station_information: str
    topic_heartbeat: str
    topic_dlq: str
    paths: Paths
    trigger_bronze: str
    trigger_silver: str
    trigger_gold: str
    watermark_delay: str
    activity_window: str
    max_offsets_per_trigger: int
    max_files_per_trigger: int

    @classmethod
    def from_env(cls) -> "Settings":
        return cls(
            kafka_bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "redpanda:9092"),
            topic_station_status=os.getenv("TOPIC_STATION_STATUS", "ecobici.station_status.v1"),
            topic_station_information=os.getenv(
                "TOPIC_STATION_INFORMATION", "ecobici.station_information.v1"
            ),
            topic_heartbeat=os.getenv("TOPIC_HEARTBEAT", "ecobici.heartbeat.v1"),
            topic_dlq=os.getenv("TOPIC_DLQ", "ecobici.dlq.v1"),
            paths=Paths(os.getenv("DATA_ROOT", "/data")),
            trigger_bronze=os.getenv("TRIGGER_BRONZE", "30 seconds"),
            trigger_silver=os.getenv("TRIGGER_SILVER", "30 seconds"),
            trigger_gold=os.getenv("TRIGGER_GOLD", "1 minute"),
            watermark_delay=os.getenv("WATERMARK_DELAY", "1 hour"),
            activity_window=os.getenv("ACTIVITY_WINDOW", "15 minutes"),
            max_offsets_per_trigger=int(os.getenv("MAX_OFFSETS_PER_TRIGGER", "20000")),
            max_files_per_trigger=int(os.getenv("MAX_FILES_PER_TRIGGER", "200")),
        )
