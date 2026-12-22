"""Lectura de las tablas gold con delta-rs (sin Spark)."""

from __future__ import annotations

import os
from datetime import datetime, timedelta, timezone

import pandas as pd
from deltalake import DeltaTable
from deltalake.exceptions import TableNotFoundError

TZ = os.getenv("DISPLAY_TZ", "America/Mexico_City")


def _path(*parts: str) -> str:
    # Se lee en cada llamada (no al importar) para que cambiar DATA_ROOT surta efecto
    root = os.getenv("DATA_ROOT", "/data")
    return "/".join([root.rstrip("/"), "lake", *parts])


def _read(path: str, filters=None, columns=None) -> pd.DataFrame:
    try:
        return DeltaTable(path).to_pandas(filters=filters, columns=columns)
    except (TableNotFoundError, FileNotFoundError):
        return pd.DataFrame()


def _local(s: pd.Series) -> pd.Series:
    s = pd.to_datetime(s, utc=True)
    return s.dt.tz_convert(TZ)


def load_current(root: str | None = None) -> pd.DataFrame:
    path = _path("gold", "station_current") if root is None else f"{root}/lake/gold/station_current"
    df = _read(path)
    if df.empty:
        return df
    df["last_reported_ts"] = _local(df["last_reported_ts"])
    bikes = pd.to_numeric(df["num_bikes_available"], errors="coerce").fillna(0)
    docks = pd.to_numeric(df["num_docks_available"], errors="coerce").fillna(0)
    total = bikes + docks
    # Hay estaciones con 0 bicis y 0 anclajes (fuera de servicio): sin división entre cero
    df["fill_ratio"] = (bikes / total.where(total > 0)).fillna(0.0).astype("float64")
    df["status"] = "disponible"
    df.loc[df["num_bikes_available"] == 0, "status"] = "vacía"
    df.loc[df["num_docks_available"] == 0, "status"] = "llena"
    df.loc[(df["is_installed"] != 1) | (df["is_renting"] != 1) | (total == 0), "status"] = "fuera de servicio"
    df["name"] = df["name"].fillna("Estación " + df["station_id"].astype(str))
    return df


def load_timeseries(hours: int = 24, root: str | None = None) -> pd.DataFrame:
    path = _path("gold", "system_timeseries") if root is None else f"{root}/lake/gold/system_timeseries"
    since = datetime.now(timezone.utc) - timedelta(hours=hours)
    df = _read(path)
    if df.empty:
        return df
    df["as_of_ts"] = pd.to_datetime(df["as_of_ts"], utc=True)
    df = df[df["as_of_ts"] >= since].sort_values("as_of_ts")
    # Varios snapshots pueden compartir el mismo as_of_ts: nos quedamos con el último calculado
    df = df.drop_duplicates("as_of_ts", keep="last")
    df["as_of_ts"] = df["as_of_ts"].dt.tz_convert(TZ)
    return df


def load_activity(hours: int = 3, root: str | None = None) -> pd.DataFrame:
    path = _path("gold", "station_activity_15m") if root is None else f"{root}/lake/gold/station_activity_15m"
    since = datetime.now(timezone.utc) - timedelta(hours=hours)
    df = _read(path)
    if df.empty:
        return df
    df["window_start"] = pd.to_datetime(df["window_start"], utc=True)
    df = df[df["window_start"] >= since]
    df["window_start"] = df["window_start"].dt.tz_convert(TZ)
    return df


def load_dq_latest(root: str | None = None) -> pd.DataFrame:
    """Resultados de la corrida de calidad más reciente."""
    path = _path("gold", "dq_results") if root is None else f"{root}/lake/gold/dq_results"
    df = _read(path)
    if df.empty:
        return df
    df["run_ts"] = _local(df["run_ts"])
    last = df.loc[df["run_ts"].idxmax(), "run_id"]
    return df[df["run_id"] == last].sort_values(["passed", "severity", "check_name"])


def load_dq_history(hours: int = 48, root: str | None = None) -> pd.DataFrame:
    path = _path("gold", "dq_results") if root is None else f"{root}/lake/gold/dq_results"
    df = _read(path, columns=["run_id", "run_ts", "check_name", "severity", "passed"])
    if df.empty:
        return df
    df["run_ts"] = pd.to_datetime(df["run_ts"], utc=True)
    df = df[df["run_ts"] >= datetime.now(timezone.utc) - timedelta(hours=hours)]
    df["run_ts"] = df["run_ts"].dt.tz_convert(TZ)
    return df


def load_gaps(root: str | None = None) -> pd.DataFrame:
    path = _path("gold", "dq_gaps") if root is None else f"{root}/lake/gold/dq_gaps"
    df = _read(path)
    if df.empty:
        return df
    for c in ("gap_start", "gap_end", "detected_ts"):
        df[c] = _local(df[c])
    df["minutos"] = (df["duration_s"] / 60).round(1)
    return df.sort_values("gap_start", ascending=False)
