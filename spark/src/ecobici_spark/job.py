"""Job de streaming: Kafka -> bronze -> silver -> gold.

Cinco queries en una sola aplicación Spark, encadenadas por tablas Delta:

  kafka ──▶ bronze/events ──▶ silver/station_status ──┬──▶ gold/station_current (+ system_timeseries)
                          └─▶ silver/station_information   └──▶ gold/station_activity_15m
"""

from __future__ import annotations

import logging
import os

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

from . import sinks, transforms
from .config import Settings

log = logging.getLogger("ecobici_spark")

SPARK_VERSION = "3.5.3"
KAFKA_PACKAGE = f"org.apache.spark:spark-sql-kafka-0-10_2.12:{SPARK_VERSION}"


def build_spark(app_name: str = "ecobici-streaming") -> SparkSession:
    builder = (
        SparkSession.builder.appName(app_name)
        .master(os.getenv("SPARK_MASTER", "local[2]"))
        .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "2g"))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC")
        # Timestamps en formato estándar de Parquet (no INT96) para que otros
        # lectores como delta-rs en el dashboard los lean sin conversiones
        .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
        .config("spark.sql.shuffle.partitions", os.getenv("SHUFFLE_PARTITIONS", "4"))
        # Estado de agregaciones en RocksDB: no vive en el heap de la JVM
        .config("spark.sql.streaming.stateStore.providerClass",
                "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider")
        .config("spark.jars.ivy", os.getenv("IVY_HOME", "/opt/ivy"))
        .config("spark.ui.showConsoleProgress", "false")
    )
    spark = configure_spark_with_delta_pip(builder, extra_packages=[KAFKA_PACKAGE]).getOrCreate()
    spark.sparkContext.setLogLevel(os.getenv("SPARK_LOG_LEVEL", "WARN"))
    return spark


def start(spark: SparkSession, s: Settings) -> None:
    p = s.paths
    sinks.bootstrap_tables(spark, p)

    # 1) Kafka -> bronze (JSON crudo, append, exactly-once con el sink de Delta)
    kafka = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", s.kafka_bootstrap_servers)
        .option("subscribe", f"{s.topic_station_status},{s.topic_station_information}")
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")  # si la retención borró offsets, sigue
        .option("maxOffsetsPerTrigger", s.max_offsets_per_trigger)
        .load()
    )
    (transforms.kafka_to_bronze(kafka).writeStream
        .queryName("bronze_events").format("delta").outputMode("append")
        .partitionBy("ingest_date")
        .option("checkpointLocation", p.checkpoint("bronze_events"))
        .trigger(processingTime=s.trigger_bronze)
        .start(p.bronze_events))

    bronze = (spark.readStream.format("delta")
              .option("maxFilesPerTrigger", s.max_files_per_trigger)
              .load(p.bronze_events))

    # 2) bronze -> silver/station_status (MERGE idempotente)
    (transforms.bronze_to_silver_status(bronze, s.topic_station_status).writeStream
        .queryName("silver_station_status")
        .foreachBatch(sinks.upsert_silver_status(p))
        .option("checkpointLocation", p.checkpoint("silver_station_status"))
        .trigger(processingTime=s.trigger_silver)
        .start())

    # 3) bronze -> silver/station_information (SCD1)
    (transforms.bronze_to_silver_information(bronze, s.topic_station_information).writeStream
        .queryName("silver_station_information")
        .foreachBatch(sinks.upsert_silver_information(p))
        .option("checkpointLocation", p.checkpoint("silver_station_information"))
        .trigger(processingTime=s.trigger_silver)
        .start())

    silver = (spark.readStream.format("delta")
              .option("maxFilesPerTrigger", s.max_files_per_trigger)
              .load(p.silver_status))

    # 4) silver -> gold/station_current + gold/system_timeseries
    (silver.writeStream
        .queryName("gold_station_current")
        .foreachBatch(sinks.update_gold_current(p))
        .option("checkpointLocation", p.checkpoint("gold_station_current"))
        .trigger(processingTime=s.trigger_gold)
        .start())

    # 5) silver -> gold/station_activity_15m (ventanas con watermark, append)
    (transforms.station_activity(silver, s.activity_window, s.watermark_delay).writeStream
        .queryName("gold_station_activity_15m").format("delta").outputMode("append")
        .option("checkpointLocation", p.checkpoint("gold_station_activity_15m"))
        .trigger(processingTime=s.trigger_gold)
        .start(p.gold_activity_15m))

    log.info("Queries activas: %s", [q.name for q in spark.streams.active])


def main() -> None:
    logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"),
                        format="%(asctime)s %(levelname)s %(name)s | %(message)s")
    settings = Settings.from_env()
    spark = build_spark()
    start(spark, settings)
    # Si cualquier query falla, el proceso termina y Docker lo reinicia desde el checkpoint
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
