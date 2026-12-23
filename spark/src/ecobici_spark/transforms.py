"""Pure transformations (DataFrame -> DataFrame).

They do not touch Kafka or Delta, so they are tested in batch with in-memory data.
They work the same on batch and streaming DataFrames.
"""

from __future__ import annotations

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from . import schemas


def _flag(col: Column) -> Column:
    """'1'/'true' -> 1, '0'/'false' -> 0, anything else -> null."""
    v = F.lower(F.trim(col))
    return (F.when(v.isin("1", "true"), F.lit(1))
             .when(v.isin("0", "false"), F.lit(0))
             .cast("int"))


# --- bronze ------------------------------------------------------------------

def kafka_to_bronze(df: DataFrame) -> DataFrame:
    """Raw Kafka columns. Bronze keeps the JSON exactly as it arrived."""
    return df.select(
        F.col("topic"),
        F.col("partition").cast("int"),
        F.col("offset").cast("long"),
        F.col("timestamp").alias("kafka_ts"),
        F.col("key").cast("string"),
        F.col("value").cast("string"),
        F.current_timestamp().alias("bronze_ingest_ts"),
        F.to_date("timestamp").alias("ingest_date"),
    )


# --- silver ------------------------------------------------------------------

def bronze_to_silver_status(bronze: DataFrame, topic: str) -> DataFrame:
    ev = F.from_json(F.col("value"), schemas.STATUS_EVENT)
    parsed = bronze.where(F.col("topic") == topic).select(ev.alias("e"))
    p = F.col("e.payload")
    last_reported_ts = F.timestamp_seconds(p["last_reported"])
    ingested_ts = F.timestamp_millis(F.col("e.ingested_at"))
    out = parsed.select(
        p["station_id"].alias("station_id"),
        p["num_bikes_available"].alias("num_bikes_available"),
        p["num_ebikes_available"].alias("num_ebikes_available"),
        p["num_bikes_disabled"].alias("num_bikes_disabled"),
        p["num_docks_available"].alias("num_docks_available"),
        p["num_docks_disabled"].alias("num_docks_disabled"),
        _flag(p["is_installed"]).alias("is_installed"),
        _flag(p["is_renting"]).alias("is_renting"),
        _flag(p["is_returning"]).alias("is_returning"),
        last_reported_ts.alias("last_reported_ts"),
        ingested_ts.alias("ingested_ts"),
        (F.col("e.ingested_at") / 1000.0 - p["last_reported"]).cast("double").alias("ingest_lag_s"),
        F.col("e.event_id").alias("event_id"),
        F.to_date(last_reported_ts).alias("event_date"),
    )
    # Corrupt JSON or missing keys -> dropped (the producer already sends invalid records to the DLQ)
    return out.where(
        F.col("station_id").isNotNull()
        & F.col("last_reported_ts").isNotNull()
        & F.col("num_bikes_available").isNotNull()
        & F.col("num_docks_available").isNotNull()
    )


def bronze_to_silver_information(bronze: DataFrame, topic: str) -> DataFrame:
    ev = F.from_json(F.col("value"), schemas.INFO_EVENT)
    parsed = bronze.where(F.col("topic") == topic).select(ev.alias("e"))
    p = F.col("e.payload")
    return parsed.select(
        p["station_id"].alias("station_id"),
        p["name"].alias("name"),
        p["short_name"].alias("short_name"),
        p["lat"].alias("lat"),
        p["lon"].alias("lon"),
        p["capacity"].alias("capacity"),
        p["region_id"].alias("region_id"),
        F.timestamp_seconds(F.col("e.feed_last_updated")).alias("feed_last_updated_ts"),
        F.current_timestamp().alias("updated_ts"),
    ).where(F.col("station_id").isNotNull() & F.col("lat").isNotNull() & F.col("lon").isNotNull())


def latest_per_key(df: DataFrame, key: str, order_col: str) -> DataFrame:
    """One row per key: the latest by order_col (batch / foreachBatch only)."""
    w = Window.partitionBy(key).orderBy(F.col(order_col).desc())
    return df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


# --- gold --------------------------------------------------------------------

def to_current_state(latest_status: DataFrame, information: DataFrame) -> DataFrame:
    """Latest state per station, enriched with name, coordinates and capacity."""
    info = information.select("station_id", "name", "lat", "lon", "capacity")
    return (
        latest_status.join(F.broadcast(info), "station_id", "left")
        .select(
            "station_id", "name", "lat", "lon", "capacity",
            "num_bikes_available", "num_ebikes_available", "num_docks_available",
            "is_installed", "is_renting", "is_returning", "last_reported_ts",
            F.current_timestamp().alias("updated_ts"),
        )
    )


def system_snapshot(current: DataFrame) -> DataFrame:
    """System-wide KPIs from the current state of every station.

    as_of_ts is the latest event (event time, not processing time), so the
    series keeps the real times when history is reprocessed.
    """
    active = (F.col("is_installed") == 1) & (F.col("is_renting") == 1)
    return current.agg(
        F.max("last_reported_ts").alias("as_of_ts"),
        F.current_timestamp().alias("computed_ts"),
        F.count("*").alias("stations_total"),
        F.sum(F.when(active, 1).otherwise(0)).cast("long").alias("stations_active"),
        F.sum(F.when(active & (F.col("num_bikes_available") == 0), 1).otherwise(0))
         .cast("long").alias("stations_empty"),
        F.sum(F.when((F.col("is_returning") == 1) & (F.col("num_docks_available") == 0), 1)
               .otherwise(0)).cast("long").alias("stations_full"),
        F.sum("num_bikes_available").cast("long").alias("bikes_available"),
        F.sum(F.coalesce("num_ebikes_available", F.lit(0))).cast("long").alias("ebikes_available"),
        F.sum("num_docks_available").cast("long").alias("docks_available"),
    )


def station_activity(silver_status: DataFrame, window: str, watermark: str | None) -> DataFrame:
    """Activity per station in fixed event-time windows.

    With a watermark, events older than the allowed delay do not enter the window;
    silver keeps them, so the window can be recomputed in batch.
    """
    src = silver_status.withWatermark("last_reported_ts", watermark) if watermark else silver_status
    return (
        src.groupBy(F.window("last_reported_ts", window).alias("w"), "station_id")
        .agg(
            F.count("*").alias("n_updates"),
            F.min("num_bikes_available").alias("min_bikes"),
            F.max("num_bikes_available").alias("max_bikes"),
            F.avg("ingest_lag_s").alias("avg_ingest_lag_s"),
            F.max("ingest_lag_s").alias("max_ingest_lag_s"),
        )
        .select(
            F.col("w.start").alias("window_start"),
            F.col("w.end").alias("window_end"),
            "station_id",
            "n_updates",
            "min_bikes",
            "max_bikes",
            (F.col("max_bikes") - F.col("min_bikes")).alias("bikes_range"),
            "avg_ingest_lag_s",
            "max_ingest_lag_s",
        )
    )
