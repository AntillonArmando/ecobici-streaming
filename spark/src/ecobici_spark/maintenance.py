"""Mantenimiento de tablas Delta: compactación (OPTIMIZE) y limpieza (VACUUM).

Spark escribe un micro-batch cada 30-60 s, lo que deja miles de archivos
pequeños por día. OPTIMIZE los junta y VACUUM borra los que ya no usa ninguna
versión dentro del periodo de retención.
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
    # Predicado sobre columnas de partición. Las particiones de "hoy" se dejan
    # en paz para no competir con el streaming que sigue escribiendo en ellas.
    where: str | None = None


def targets(p: Paths) -> list[Target]:
    return [
        Target("bronze_events", p.bronze_events, "ingest_date < current_date()"),
        # silver recibe MERGE: se compactan particiones de hace 2+ días para evitar
        # conflictos de concurrencia con el streaming (ConcurrentDeleteReadException)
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
    """Retención de 7 días: los streams y el time travel pueden leer una semana atrás."""
    done = []
    for path in [p.bronze_events, p.silver_status, p.silver_information, p.gold_current,
                 p.gold_system_ts, p.gold_activity_15m, p.gold_dq_results, p.gold_dq_gaps]:
        if DeltaTable.isDeltaTable(spark, path):
            DeltaTable.forPath(spark, path).vacuum(retain_hours)
            done.append(path)
            log.info("VACUUM %s (%d h)", path, retain_hours)
    return done


def table_stats(spark: SparkSession, p: Paths) -> dict[str, dict]:
    """Número de archivos y tamaño por tabla, para ver el efecto de OPTIMIZE."""
    out = {}
    for name, path in [("bronze_events", p.bronze_events), ("silver_station_status", p.silver_status),
                       ("gold_station_activity_15m", p.gold_activity_15m)]:
        if DeltaTable.isDeltaTable(spark, path):
            d = DeltaTable.forPath(spark, path).detail().first()
            out[name] = {"files": d["numFiles"], "mb": round(d["sizeInBytes"] / 1e6, 1)}
    return out
