import json
import os
import uuid

import numpy as np
import pandas as pd
import pytest
from deltalake import write_deltalake

N = 50


def _utc(s):
    return pd.to_datetime(s, utc=True).astype("datetime64[us, UTC]")


def build_lake(root: str, with_zero_station: bool = True) -> None:
    """Tablas gold de ejemplo con el mismo esquema que escribe Spark."""
    rng = np.random.default_rng(7)
    now = pd.Timestamp.now(tz="UTC").floor("s")
    bikes = rng.integers(0, 20, N).astype("int32")
    docks = rng.integers(0, 20, N).astype("int32")
    if with_zero_station:  # estaciones reales con 0 bicis y 0 anclajes (bug que ya tuvimos)
        bikes[:3] = 0
        docks[:3] = 0
    cur = pd.DataFrame({
        "station_id": [str(i) for i in range(1, N + 1)],
        "name": [f"{i:03d} Estación" for i in range(1, N + 1)],
        "lat": rng.uniform(19.35, 19.45, N), "lon": rng.uniform(-99.21, -99.13, N),
        "capacity": (bikes + docks).astype("int32"),
        "num_bikes_available": bikes, "num_ebikes_available": np.zeros(N, "int32"),
        "num_docks_available": docks, "is_installed": np.ones(N, "int32"),
        "is_renting": np.ones(N, "int32"), "is_returning": np.ones(N, "int32"),
        "last_reported_ts": _utc(now - pd.to_timedelta(rng.integers(5, 600, N), "s")),
        "updated_ts": _utc(pd.Series([now] * N)),
    })
    cur.loc[4, "name"] = None
    write_deltalake(f"{root}/lake/gold/station_current", cur, mode="overwrite")

    t = pd.date_range(now - pd.Timedelta("6h"), now, freq="5min")
    ts = pd.DataFrame({"as_of_ts": _utc(t), "computed_ts": _utc(t),
                       "stations_total": N, "stations_active": N, "stations_empty": 3,
                       "stations_full": 2, "bikes_available": 400, "ebikes_available": 0,
                       "docks_available": 500})
    write_deltalake(f"{root}/lake/gold/system_timeseries", ts, mode="overwrite")

    w = pd.date_range(now.floor("15min") - pd.Timedelta("2h"), periods=4, freq="15min")
    act = pd.DataFrame([(ws, ws + pd.Timedelta("15min"), str(i), 3, 1, 5, 4, 5.0, 9.0)
                        for ws in w for i in range(1, 11)],
                       columns=["window_start", "window_end", "station_id", "n_updates",
                                "min_bikes", "max_bikes", "bikes_range",
                                "avg_ingest_lag_s", "max_ingest_lag_s"])
    act["window_start"], act["window_end"] = _utc(act["window_start"]), _utc(act["window_end"])
    for c in ("n_updates",):
        act[c] = act[c].astype("int64")
    for c in ("min_bikes", "max_bikes", "bikes_range"):
        act[c] = act[c].astype("int32")
    write_deltalake(f"{root}/lake/gold/station_activity_15m", act, mode="overwrite")

    rid = str(uuid.uuid4())
    dq = pd.DataFrame([(rid, now, "producer_alive", "critical", True, 12.0, 180.0, "{}"),
                       (rid, now, "ingest_gaps", "critical", False, 34925.0, 300.0,
                        json.dumps({"gaps": [{"minutes": 582.1}]})),
                       (rid, now, "dlq_messages", "warning", True, 0.0, 0.0, "{}")],
                      columns=["run_id", "run_ts", "check_name", "severity", "passed",
                               "observed", "threshold", "details"])
    dq["run_ts"] = _utc(dq["run_ts"])
    write_deltalake(f"{root}/lake/gold/dq_results", dq, mode="overwrite")

    gaps = pd.DataFrame({"gap_start": _utc(pd.Series([now - pd.Timedelta("10h")])),
                         "gap_end": _utc(pd.Series([now - pd.Timedelta("20min")])),
                         "duration_s": [34925.0], "detected_ts": _utc(pd.Series([now]))})
    write_deltalake(f"{root}/lake/gold/dq_gaps", gaps, mode="overwrite")


@pytest.fixture
def lake(tmp_path, monkeypatch):
    build_lake(str(tmp_path))
    monkeypatch.setenv("DATA_ROOT", str(tmp_path))
    return str(tmp_path)


@pytest.fixture
def empty_lake(tmp_path, monkeypatch):
    monkeypatch.setenv("DATA_ROOT", str(tmp_path))
    return str(tmp_path)
