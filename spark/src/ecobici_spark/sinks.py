"""Escrituras a Delta: creación de tablas y funciones foreachBatch con MERGE."""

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
    """Crea la tabla vacía si no existe, para que los readStream no fallen al arrancar."""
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
    """MERGE insert-only por (station_id, last_reported_ts).

    Hace a silver idempotente: si el productor se reinicia y reenvía las 677
    estaciones, o si Spark reprocesa un micro-batch, no se duplican filas.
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
        # Filtro explícito por partición: Delta solo lee las fechas del batch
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
        log.info("silver_status batch %d: fechas %s", batch_id, dates)
    return _fn


def upsert_silver_information(p: Paths):
    """SCD tipo 1: una fila por estación con su versión más reciente."""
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
    """Actualiza el estado actual por estación y agrega un snapshot del sistema."""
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
            # Solo avanza: un evento atrasado no pisa un estado más nuevo
            .whenMatchedUpdateAll(condition="s.last_reported_ts > t.last_reported_ts")
            .whenNotMatchedInsertAll()
            .execute()
        )
        # Rellena nombre/coordenadas de estaciones que llegaron antes que su catálogo
        (
            DeltaTable.forPath(spark, p.gold_current).alias("t")
            .merge(info.alias("i"), "t.station_id = i.station_id AND t.name IS NULL")
            .whenMatchedUpdate(set={"name": "i.name", "lat": "i.lat", "lon": "i.lon",
                                    "capacity": "i.capacity"})
            .execute()
        )
        snap = transforms.system_snapshot(spark.read.format("delta").load(p.gold_current))
        (snap.write.format("delta").mode("append")
             # Idempotente: si Spark reintenta este batch, Delta ignora la escritura repetida
             .option("txnAppId", "gold_system_ts").option("txnVersion", batch_id)
             .save(p.gold_system_ts))
    return _fn
