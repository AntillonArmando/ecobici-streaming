"""Esquemas explícitos. Nunca inferimos esquema en streaming."""

from pyspark.sql.types import (
    DateType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# Las banderas is_* y los IDs se leen como string: GBFS 1.0 usa 0/1 pero otras
# versiones usan true/false, y el casting a int de "true" daría null en silencio.
STATUS_PAYLOAD = StructType([
    StructField("station_id", StringType()),
    StructField("num_bikes_available", IntegerType()),
    StructField("num_ebikes_available", IntegerType()),
    StructField("num_bikes_disabled", IntegerType()),
    StructField("num_docks_available", IntegerType()),
    StructField("num_docks_disabled", IntegerType()),
    StructField("is_installed", StringType()),
    StructField("is_renting", StringType()),
    StructField("is_returning", StringType()),
    StructField("last_reported", LongType()),
])

INFO_PAYLOAD = StructType([
    StructField("station_id", StringType()),
    StructField("name", StringType()),
    StructField("short_name", StringType()),
    StructField("lat", DoubleType()),
    StructField("lon", DoubleType()),
    StructField("capacity", IntegerType()),
    StructField("region_id", StringType()),
])


def envelope(payload: StructType) -> StructType:
    return StructType([
        StructField("event_id", StringType()),
        StructField("event_type", StringType()),
        StructField("schema_version", IntegerType()),
        StructField("source", StringType()),
        StructField("event_time", LongType()),
        StructField("feed_last_updated", LongType()),
        StructField("ingested_at", LongType()),
        StructField("payload", payload),
    ])


STATUS_EVENT = envelope(STATUS_PAYLOAD)
INFO_EVENT = envelope(INFO_PAYLOAD)

# --- Esquemas de las tablas (se crean vacías al arrancar) -------------------

BRONZE_EVENTS = StructType([
    StructField("topic", StringType()),
    StructField("partition", IntegerType()),
    StructField("offset", LongType()),
    StructField("kafka_ts", TimestampType()),
    StructField("key", StringType()),
    StructField("value", StringType()),
    StructField("bronze_ingest_ts", TimestampType()),
    StructField("ingest_date", DateType()),
])

SILVER_STATUS = StructType([
    StructField("station_id", StringType()),
    StructField("num_bikes_available", IntegerType()),
    StructField("num_ebikes_available", IntegerType()),
    StructField("num_bikes_disabled", IntegerType()),
    StructField("num_docks_available", IntegerType()),
    StructField("num_docks_disabled", IntegerType()),
    StructField("is_installed", IntegerType()),
    StructField("is_renting", IntegerType()),
    StructField("is_returning", IntegerType()),
    StructField("last_reported_ts", TimestampType()),
    StructField("ingested_ts", TimestampType()),
    StructField("ingest_lag_s", DoubleType()),
    StructField("event_id", StringType()),
    StructField("event_date", DateType()),
])

SILVER_INFORMATION = StructType([
    StructField("station_id", StringType()),
    StructField("name", StringType()),
    StructField("short_name", StringType()),
    StructField("lat", DoubleType()),
    StructField("lon", DoubleType()),
    StructField("capacity", IntegerType()),
    StructField("region_id", StringType()),
    StructField("feed_last_updated_ts", TimestampType()),
    StructField("updated_ts", TimestampType()),
])

GOLD_CURRENT = StructType([
    StructField("station_id", StringType()),
    StructField("name", StringType()),
    StructField("lat", DoubleType()),
    StructField("lon", DoubleType()),
    StructField("capacity", IntegerType()),
    StructField("num_bikes_available", IntegerType()),
    StructField("num_ebikes_available", IntegerType()),
    StructField("num_docks_available", IntegerType()),
    StructField("is_installed", IntegerType()),
    StructField("is_renting", IntegerType()),
    StructField("is_returning", IntegerType()),
    StructField("last_reported_ts", TimestampType()),
    StructField("updated_ts", TimestampType()),
])

GOLD_SYSTEM_TS = StructType([
    StructField("as_of_ts", TimestampType()),
    StructField("computed_ts", TimestampType()),
    StructField("stations_total", LongType()),
    StructField("stations_active", LongType()),
    StructField("stations_empty", LongType()),
    StructField("stations_full", LongType()),
    StructField("bikes_available", LongType()),
    StructField("ebikes_available", LongType()),
    StructField("docks_available", LongType()),
])

GOLD_ACTIVITY = StructType([
    StructField("window_start", TimestampType()),
    StructField("window_end", TimestampType()),
    StructField("station_id", StringType()),
    StructField("n_updates", LongType()),
    StructField("min_bikes", IntegerType()),
    StructField("max_bikes", IntegerType()),
    StructField("bikes_range", IntegerType()),
    StructField("avg_ingest_lag_s", DoubleType()),
    StructField("max_ingest_lag_s", DoubleType()),
])
