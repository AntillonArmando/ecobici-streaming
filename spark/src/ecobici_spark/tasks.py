"""Puntos de entrada batch que llama Airflow. Cada uno abre y cierra su sesión de Spark."""

from __future__ import annotations

import logging
import os
from contextlib import contextmanager

log = logging.getLogger(__name__)


@contextmanager
def _spark(app: str):
    # Los batch corren dentro del worker de Airflow: menos memoria que el streaming
    os.environ.setdefault("SPARK_DRIVER_MEMORY", "1g")
    from .job import build_spark

    spark = build_spark(app)
    try:
        yield spark
    finally:
        spark.stop()


def data_quality() -> dict:
    from . import quality
    from .config import Settings

    with _spark("ecobici-dq") as spark:
        return quality.summarize(quality.run_quality(spark, Settings.from_env()))


def optimize() -> dict:
    from . import maintenance
    from .config import Settings

    p = Settings.from_env().paths
    with _spark("ecobici-optimize") as spark:
        before = maintenance.table_stats(spark, p)
        result = maintenance.optimize(spark, p)
        after = maintenance.table_stats(spark, p)
    return {"before": before, "after": after, "optimize": result}


def vacuum(retain_hours: int = 168) -> list[str]:
    from . import maintenance
    from .config import Settings

    with _spark("ecobici-vacuum") as spark:
        return maintenance.vacuum(spark, Settings.from_env().paths, retain_hours)
