"""Delta writes: table creation and foreachBatch functions with MERGE."""

from __future__ import annotations

import logging

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from . import schemas, transforms
from .config import Paths

log = logging.getLogger(__name__)


def ensure_table(spark: SparkSession, path: str, schema: StructType,
                 partition_by: list[str] | None = None) -> None:
    """Create the table empty if it does not exist, so readStream does not fail on startup."""
    builder = DeltaTable.createIfNotExists(spark).location(path).addColumns(schema)
    if partition_by:
        builder = builder.partitionedBy(*partition_by)
    builder.execute()


def bootstrap_tables(spark: SparkSession, p: Paths) -> None:
    ensure_table(spark, p.bronze_events, schemas.BRONZE_EVENTS, ["ingest_date"])
    ensure_table(spark, p.silver_status, schemas.SILVER_STATUS, ["event_date"])
    ensure_table(spark, p.silver_information, schemas.SILVER_INFORMATION)
    ensure_table(spark, p.gold_current, schemas.GOLD_CURRENT)
    ensure_table(spark, p.gold_system_ts, schemas.GOLD_SYSTEM_TS)
    ensure_table(spark, p.gold_activity_15m, schemas.GOLD_ACTIVITY)


def upsert_silver_status(p: Paths):
    """Insert-only MERGE on (station_id, last_reported_ts).

    Makes silver idempotent: if the producer restarts and resends all 677
    stations, or Spark reprocesses a micro-batch, no rows are duplicated.
    """
    def _fn(batch: DataFrame, batch_id: int) -> None:
        batch = batch.dropDuplicates(["station_id", "last_reported_ts"]).persist()
        try:
            _merge(batch, batch_id)
        finally:
            batch.unpersist()

    def _merge(batch: DataFrame, batch_id: int) -> None:
        dates = [r.event_date for r in batch.select("event_date").distinct().collect()]
        if not dates:
            return
        # Explicit partition filter: Delta only reads the dates in the batch
        date_list = ", ".join(f"DATE'{d.isoformat()}'" for d in dates)
        (
            DeltaTable.forPath(batch.sparkSession, p.silver_status).alias("t")
            .merge(
                batch.alias("s"),
                f"t.event_date IN ({date_list}) "
                "AND t.station_id = s.station_id "
                "AND t.last_reported_ts = s.last_reported_ts",
            )
            .whenNotMatchedInsertAll()
            .execute()
        )
        log.info("silver_status batch %d: dates %s", batch_id, dates)
    return _fn


def upsert_silver_information(p: Paths):
    """SCD type 1: one row per station with its latest version."""
    def _fn(batch: DataFrame, batch_id: int) -> None:
        latest = transforms.latest_per_key(batch, "station_id", "feed_last_updated_ts")
        (
            DeltaTable.forPath(batch.sparkSession, p.silver_information).alias("t")
            .merge(latest.alias("s"), "t.station_id = s.station_id")
            .whenMatchedUpdateAll(condition="s.feed_last_updated_ts >= t.feed_last_updated_ts")
            .whenNotMatchedInsertAll()
            .execute()
        )
    return _fn


def update_gold_current(p: Paths):
    """Update the current state per station and append a system snapshot."""
    def _fn(batch: DataFrame, batch_id: int) -> None:
        spark = batch.sparkSession
        if batch.isEmpty():
            return
        latest = transforms.latest_per_key(batch, "station_id", "last_reported_ts")
        info = spark.read.format("delta").load(p.silver_information)
        current = transforms.to_current_state(latest, info)
        (
            DeltaTable.forPath(spark, p.gold_current).alias("t")
            .merge(current.alias("s"), "t.station_id = s.station_id")
            # Only moves forward: a late event never overwrites a newer state
            .whenMatchedUpdateAll(condition="s.last_reported_ts > t.last_reported_ts")
            .whenNotMatchedInsertAll()
            .execute()
        )
        # Fill in name/coordinates for stations that arrived before their catalog entry
        (
            DeltaTable.forPath(spark, p.gold_current).alias("t")
            .merge(info.alias("i"), "t.station_id = i.station_id AND t.name IS NULL")
            .whenMatchedUpdate(set={"name": "i.name", "lat": "i.lat", "lon": "i.lon",
                                    "capacity": "i.capacity"})
            .execute()
        )
        snap = transforms.system_snapshot(spark.read.format("delta").load(p.gold_current))
        (snap.write.format("delta").mode("append")
             # Idempotent: if Spark retries this batch, Delta ignores the repeated write
             .option("txnAppId", "gold_system_ts").option("txnVersion", batch_id)
             .save(p.gold_system_ts))
    return _fn
