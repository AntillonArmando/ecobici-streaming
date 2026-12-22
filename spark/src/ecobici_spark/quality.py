"""Checks de calidad de datos.

Las funciones de evaluación son puras (reciben DataFrames ya cargados), así que
se prueban sin Kafka ni Delta. `run_quality` es la parte que lee y escribe.
"""

from __future__ import annotations

import json
import logging
import uuid
from dataclasses import asdict, dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

log = logging.getLogger(__name__)

HEARTBEAT = StructType([
    StructField("ts", LongType()),
    StructField("status", StringType()),
    StructField("received", LongType()),
    StructField("published", LongType()),
    StructField("feed_age_s", DoubleType()),
    StructField("error", StringType()),
])

DQ_RESULTS = StructType([
    StructField("run_id", StringType()),
    StructField("run_ts", TimestampType()),
    StructField("check_name", StringType()),
    StructField("severity", StringType()),
    StructField("passed", BooleanType()),
    StructField("observed", DoubleType()),
    StructField("threshold", DoubleType()),
    StructField("details", StringType()),
])

DQ_GAPS = StructType([
    StructField("gap_start", TimestampType()),
    StructField("gap_end", TimestampType()),
    StructField("duration_s", DoubleType()),
    StructField("detected_ts", TimestampType()),
])


@dataclass(frozen=True)
class Thresholds:
    producer_silence_s: float = 180       # sin heartbeat por más de 3 min = productor caído
    max_gap_s: float = 300                # hueco de ingesta: más de 5 min entre heartbeats
    gap_lookback_h: float = 2             # y solo huecos que terminaron hace poco
    error_ratio: float = 0.2              # >20% de ciclos con error en la última hora
    source_age_s: float = 300             # el feed de ECOBICI no se actualiza hace 5 min
    lake_lag_s: float = 600               # Kafka va 10 min adelante de bronze = Spark atorado
    stale_station_h: float = 24           # estación activa sin reportar en 24 h
    stale_stations_max: float = 10
    capacity_tolerance: int = 2


@dataclass
class CheckResult:
    check_name: str
    severity: str           # "critical" | "warning"
    passed: bool
    observed: float | None
    threshold: float | None
    details: dict[str, Any] = field(default_factory=dict)


# --- parsing -----------------------------------------------------------------

def parse_heartbeats(kafka_df: DataFrame) -> DataFrame:
    hb = F.from_json(F.col("value").cast("string"), HEARTBEAT).alias("h")
    return (kafka_df.select(hb)
            .select(F.timestamp_millis("h.ts").alias("ts"), "h.status", "h.received",
                    "h.published", "h.feed_age_s", "h.error")
            .where(F.col("ts").isNotNull()))


def find_gaps(heartbeats: DataFrame, max_gap_s: float) -> DataFrame:
    """Huecos entre heartbeats consecutivos mayores a max_gap_s."""
    w = Window.orderBy("ts")
    return (heartbeats.select("ts")
            .withColumn("prev_ts", F.lag("ts").over(w))
            .withColumn("duration_s",
                        (F.unix_micros("ts") - F.unix_micros("prev_ts")) / 1e6)
            .where(F.col("duration_s") > max_gap_s)
            .select(F.col("prev_ts").alias("gap_start"), F.col("ts").alias("gap_end"),
                    "duration_s"))


def unseen_gaps(gaps: DataFrame, known: DataFrame | None) -> DataFrame:
    """Huecos que no estaban registrados en gold/dq_gaps: cada hueco alerta una sola vez."""
    if known is None:
        return gaps
    return gaps.join(known.select("gap_start"), "gap_start", "left_anti")


# --- evaluación (pura) -------------------------------------------------------

def _secs(a: datetime, b: datetime) -> float:
    return (a - b).total_seconds()


def _naive_utc(dt: datetime) -> datetime:
    return dt.astimezone(timezone.utc).replace(tzinfo=None) if dt.tzinfo else dt


def evaluate(
    *,
    now: datetime,
    heartbeats: DataFrame,
    gaps: DataFrame,
    kafka_status_max_ts: datetime | None,
    bronze_max_kafka_ts: datetime | None,
    silver_recent: DataFrame,
    current: DataFrame,
    dlq_count: int,
    t: Thresholds = Thresholds(),
) -> list[CheckResult]:
    """Corre todos los checks. `now` y los timestamps son UTC sin tzinfo (como los da Spark)."""
    now = _naive_utc(now)
    out: list[CheckResult] = []

    # 1. ¿El productor está vivo?
    last = heartbeats.agg(F.max("ts").alias("m")).first()["m"]
    # max(0, ...): un heartbeat puede llegar mientras corre el check y quedar "en el futuro"
    silence = max(0.0, _secs(now, last)) if last else None
    out.append(CheckResult(
        "producer_alive", "critical",
        passed=silence is not None and silence <= t.producer_silence_s,
        observed=silence, threshold=t.producer_silence_s,
        details={"last_heartbeat": str(last) if last else None},
    ))

    # 2. Ciclos con error en la última hora
    hour = heartbeats.where(F.col("ts") >= F.lit(now - timedelta(hours=1)))
    agg = hour.agg(F.count("*").alias("n"),
                   F.sum(F.when(F.col("status") == "error", 1).otherwise(0)).alias("err")).first()
    ratio = (agg["err"] / agg["n"]) if agg["n"] else 0.0
    last_err = (hour.where(F.col("status") == "error").orderBy(F.col("ts").desc())
                .select("error").first())
    out.append(CheckResult(
        "producer_errors", "warning", passed=ratio <= t.error_ratio,
        observed=ratio, threshold=t.error_ratio,
        details={"cycles": agg["n"], "errors": agg["err"] or 0,
                 "last_error": last_err["error"] if last_err else None},
    ))

    # 3. Huecos de ingesta recientes
    recent = gaps.where(F.col("gap_end") >= F.lit(now - timedelta(hours=t.gap_lookback_h)))
    rows = recent.orderBy(F.col("duration_s").desc()).limit(5).collect()
    worst = rows[0]["duration_s"] if rows else 0.0
    out.append(CheckResult(
        "ingest_gaps", "critical", passed=not rows, observed=worst, threshold=t.max_gap_s,
        details={"gaps": [{"start": str(r["gap_start"]), "end": str(r["gap_end"]),
                           "minutes": round(r["duration_s"] / 60, 1)} for r in rows]},
    ))

    # 4. ¿El feed de ECOBICI está fresco?
    last_ok = (heartbeats.where(F.col("status") == "ok").orderBy(F.col("ts").desc())
               .select("feed_age_s").first())
    age = last_ok["feed_age_s"] if last_ok else None
    out.append(CheckResult(
        "source_freshness", "warning", passed=age is not None and age <= t.source_age_s,
        observed=age, threshold=t.source_age_s, details={},
    ))

    # 5. ¿Spark va al día con Kafka?
    if kafka_status_max_ts is None:
        lag, ok = 0.0, True  # Kafka sin mensajes recientes: nada que procesar
    elif bronze_max_kafka_ts is None:
        lag, ok = None, False
    else:
        lag = max(0.0, _secs(kafka_status_max_ts, bronze_max_kafka_ts))
        ok = lag <= t.lake_lag_s
    out.append(CheckResult(
        "lake_lag", "critical", passed=ok, observed=lag, threshold=t.lake_lag_s,
        details={"kafka_max_ts": str(kafka_status_max_ts), "bronze_max_ts": str(bronze_max_kafka_ts)},
    ))

    # 6. Duplicados en silver (el MERGE debería dejarlos en 0)
    dups = (silver_recent.groupBy("station_id", "last_reported_ts").count()
            .where("count > 1").count())
    out.append(CheckResult("silver_duplicates", "critical", passed=dups == 0,
                           observed=float(dups), threshold=0.0, details={}))

    # 7. Valores inválidos en silver
    bad = silver_recent.where(
        F.col("num_bikes_available").isNull() | F.col("num_docks_available").isNull()
        | (F.col("num_bikes_available") < 0) | (F.col("num_docks_available") < 0)
    ).count()
    out.append(CheckResult("silver_invalid_values", "critical", passed=bad == 0,
                           observed=float(bad), threshold=0.0,
                           details={"rows_checked": silver_recent.count()}))

    # 8. Bicis + anclajes mayor que la capacidad
    over = current.where(
        F.col("capacity").isNotNull()
        & ((F.col("num_bikes_available") + F.col("num_docks_available"))
           > F.col("capacity") + t.capacity_tolerance)
    )
    over_ids = [r["station_id"] for r in over.select("station_id").limit(10).collect()]
    n_over = over.count()
    out.append(CheckResult("capacity_mismatch", "warning", passed=n_over == 0,
                           observed=float(n_over), threshold=0.0,
                           details={"stations": over_ids}))

    # 9. Estaciones sin catálogo
    orphans = current.where(F.col("name").isNull())
    n_orph = orphans.count()
    out.append(CheckResult("orphan_stations", "warning", passed=n_orph == 0,
                           observed=float(n_orph), threshold=0.0,
                           details={"stations": [r["station_id"] for r in
                                                 orphans.select("station_id").limit(10).collect()]}))

    # 10. Estaciones activas que llevan mucho sin reportar
    stale = current.where(
        (F.col("is_installed") == 1) & (F.col("is_renting") == 1)
        & (F.col("last_reported_ts") < F.lit(now - timedelta(hours=t.stale_station_h)))
    )
    n_stale = stale.count()
    sample = stale.orderBy("last_reported_ts").select("station_id", "name", "last_reported_ts").limit(10)
    out.append(CheckResult(
        "stale_stations", "warning", passed=n_stale <= t.stale_stations_max,
        observed=float(n_stale), threshold=t.stale_stations_max,
        details={"stations": [{"id": r["station_id"], "name": r["name"],
                               "last_reported": str(r["last_reported_ts"])} for r in sample.collect()]},
    ))

    # 11. Mensajes en la dead letter queue
    out.append(CheckResult("dlq_messages", "warning", passed=dlq_count == 0,
                           observed=float(dlq_count), threshold=0.0, details={}))
    return out


def to_rows(results: list[CheckResult], run_id: str, run_ts: datetime) -> list[tuple]:
    return [(run_id, _naive_utc(run_ts), r.check_name, r.severity, bool(r.passed),
             None if r.observed is None else float(r.observed),
             None if r.threshold is None else float(r.threshold),
             json.dumps(r.details, ensure_ascii=False, default=str))
            for r in results]


# --- I/O ---------------------------------------------------------------------

def _read_kafka(spark: SparkSession, servers: str, topic: str, since_ms: int) -> DataFrame:
    return (spark.read.format("kafka")
            .option("kafka.bootstrap.servers", servers)
            .option("subscribe", topic)
            .option("startingTimestamp", str(since_ms))
            # si no hay mensajes posteriores a since_ms, empieza al final en vez de fallar
            .option("startingOffsetsByTimestampStrategy", "latest")
            .option("endingOffsets", "latest")
            .load())


def run_quality(spark: SparkSession, settings, lookback_h: int = 24,
                t: Thresholds = Thresholds()) -> list[CheckResult]:
    from delta.tables import DeltaTable

    from .sinks import ensure_table

    p = settings.paths
    now = datetime.now(timezone.utc)
    since_ms = int((now - timedelta(hours=lookback_h)).timestamp() * 1000)
    servers = settings.kafka_bootstrap_servers

    hb = parse_heartbeats(_read_kafka(spark, servers, settings.topic_heartbeat, since_ms)).cache()
    gaps = find_gaps(hb, t.max_gap_s).cache()
    kafka_max = (_read_kafka(spark, servers, settings.topic_station_status, since_ms)
                 .agg(F.max("timestamp")).first()[0])
    dlq_count = _read_kafka(spark, servers, settings.topic_dlq, since_ms).count()

    bronze_max = (spark.read.format("delta").load(p.bronze_events)
                  .where(F.col("topic") == settings.topic_station_status)
                  .where(F.col("ingest_date") >= F.date_sub(F.current_date(), 1))
                  .agg(F.max("kafka_ts")).first()[0])
    silver_recent = (spark.read.format("delta").load(p.silver_status)
                     .where(F.col("event_date") >= F.date_sub(F.current_date(), 1)))
    current = spark.read.format("delta").load(p.gold_current)

    ensure_table(spark, p.gold_dq_results, DQ_RESULTS)
    ensure_table(spark, p.gold_dq_gaps, DQ_GAPS)
    known = spark.read.format("delta").load(p.gold_dq_gaps)
    fresh_gaps = unseen_gaps(gaps, known).cache()

    results = evaluate(now=now, heartbeats=hb, gaps=fresh_gaps, kafka_status_max_ts=kafka_max,
                       bronze_max_kafka_ts=bronze_max, silver_recent=silver_recent,
                       current=current, dlq_count=dlq_count, t=t)

    # Resultados (append) y huecos (MERGE por gap_start: se registra cada hueco una vez)
    run_id = str(uuid.uuid4())
    spark.createDataFrame(to_rows(results, run_id, now), DQ_RESULTS) \
        .write.format("delta").mode("append").save(p.gold_dq_results)
    new_gaps = gaps.withColumn("detected_ts", F.lit(_naive_utc(now)).cast("timestamp"))
    (DeltaTable.forPath(spark, p.gold_dq_gaps).alias("t")
        .merge(new_gaps.alias("s"), "t.gap_start = s.gap_start")
        .whenNotMatchedInsertAll().execute())

    for r in results:
        log.info("%-22s %-8s %s observed=%s", r.check_name, r.severity,
                 "PASS" if r.passed else "FAIL", r.observed)
    hb.unpersist()
    gaps.unpersist()
    fresh_gaps.unpersist()
    return results


def summarize(results: list[CheckResult]) -> dict[str, Any]:
    failed = [r for r in results if not r.passed]
    return {
        "critical_failed": [asdict(r) for r in failed if r.severity == "critical"],
        "warnings": [asdict(r) for r in failed if r.severity == "warning"],
        "passed": sum(r.passed for r in results),
        "total": len(results),
    }
