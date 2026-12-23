"""Delta table maintenance: compaction (OPTIMIZE) and cleanup (VACUUM).

Spark writes a micro-batch every 30-60 s, which leaves thousands of small files
per day. OPTIMIZE merges them, and VACUUM deletes the ones no version within the
retention period uses anymore.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass

from delta.tables import DeltaTable
from pyspark.sql import SparkSession

from .config import Paths

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class Target:
    name: str
    path: str
    # Predicate on partition columns. Today's partitions are left alone so this
    # does not compete with the stream that is still writing to them.
    where: str | None = None


def targets(p: Paths) -> list[Target]:
    return [
        Target("bronze_events", p.bronze_events, "ingest_date < current_date()"),
        # silver receives MERGEs: only partitions 2+ days old are compacted, to avoid
        # concurrency conflicts with the stream (ConcurrentDeleteReadException)
        Target("silver_station_status", p.silver_status, "event_date < date_sub(current_date(), 1)"),
        Target("gold_system_timeseries", p.gold_system_ts),
        Target("gold_station_activity_15m", p.gold_activity_15m),
        Target("gold_dq_results", p.gold_dq_results),
    ]


def optimize(spark: SparkSession, p: Paths) -> dict[str, dict]:
    out = {}
    for t in targets(p):
        if not DeltaTable.isDeltaTable(spark, t.path):
            continue
        opt = DeltaTable.forPath(spark, t.path).optimize()
        if t.where:
            opt = opt.where(t.where)
        m = opt.executeCompaction().select("metrics.*").first()
        out[t.name] = {"files_removed": m["numFilesRemoved"], "files_added": m["numFilesAdded"]}
        log.info("OPTIMIZE %s: %s", t.name, out[t.name])
    return out


def vacuum(spark: SparkSession, p: Paths, retain_hours: int = 168) -> list[str]:
    """7-day retention: streams and time travel can read one week back."""
    done = []
    for path in [p.bronze_events, p.silver_status, p.silver_information, p.gold_current,
                 p.gold_system_ts, p.gold_activity_15m, p.gold_dq_results, p.gold_dq_gaps]:
        if DeltaTable.isDeltaTable(spark, path):
            DeltaTable.forPath(spark, path).vacuum(retain_hours)
            done.append(path)
            log.info("VACUUM %s (%d h)", path, retain_hours)
    return done


def table_stats(spark: SparkSession, p: Paths) -> dict[str, dict]:
    """File count and size per table, to see the effect of OPTIMIZE."""
    out = {}
    for name, path in [("bronze_events", p.bronze_events), ("silver_station_status", p.silver_status),
                       ("gold_station_activity_15m", p.gold_activity_15m)]:
        if DeltaTable.isDeltaTable(spark, path):
            d = DeltaTable.forPath(spark, path).detail().first()
            out[name] = {"files": d["numFiles"], "mb": round(d["sizeInBytes"] / 1e6, 1)}
    return out
