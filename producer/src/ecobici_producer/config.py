from __future__ import annotations

import os
from dataclasses import dataclass


def _bool(value: str | None, default: bool) -> bool:
    if value is None:
        return default
    return value.strip().lower() in {"1", "true", "yes", "y", "si", "sí"}


@dataclass(frozen=True)
class Settings:
    gbfs_discovery_url: str
    gbfs_language: str
    kafka_bootstrap_servers: str
    topic_station_status: str
    topic_station_information: str
    topic_dlq: str
    topic_heartbeat: str
    poll_interval_seconds: int
    station_info_refresh_seconds: int
    publish_only_changes: bool
    log_level: str

    @classmethod
    def from_env(cls) -> "Settings":
        return cls(
            gbfs_discovery_url=os.getenv(
                "GBFS_DISCOVERY_URL", "https://gbfs.mex.lyftbikes.com/gbfs/gbfs.json"
            ),
            gbfs_language=os.getenv("GBFS_LANGUAGE", "es"),
            kafka_bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092"),
            topic_station_status=os.getenv("TOPIC_STATION_STATUS", "ecobici.station_status.v1"),
            topic_station_information=os.getenv(
                "TOPIC_STATION_INFORMATION", "ecobici.station_information.v1"
            ),
            topic_dlq=os.getenv("TOPIC_DLQ", "ecobici.dlq.v1"),
            topic_heartbeat=os.getenv("TOPIC_HEARTBEAT", "ecobici.heartbeat.v1"),
            poll_interval_seconds=int(os.getenv("POLL_INTERVAL_SECONDS", "30")),
            station_info_refresh_seconds=int(os.getenv("STATION_INFO_REFRESH_SECONDS", "3600")),
            publish_only_changes=_bool(os.getenv("PUBLISH_ONLY_CHANGES"), True),
            log_level=os.getenv("LOG_LEVEL", "INFO").upper(),
        )
