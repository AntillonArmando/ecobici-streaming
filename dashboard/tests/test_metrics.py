import pandas as pd
import pytest
from deltalake import write_deltalake

import metrics


def test_outage_backlog_is_kept_out_of_steady_state(tmp_path, monkeypatch):
    """2 h running, 8 h gap, 2 h running. The first poll after the gap sees 8 h old changes."""
    monkeypatch.setenv("DATA_ROOT", str(tmp_path))
    t0 = pd.Timestamp("2026-12-20 06:00", tz="UTC")
    up = [t0 + pd.Timedelta(minutes=m) for m in [*range(0, 121), *range(600, 721)]]
    seen = pd.Series(up).astype("datetime64[us, UTC]")
    lag = [28800.0 if t == t0 + pd.Timedelta(minutes=600) else 20.0 for t in up]
    write_deltalake(f"{tmp_path}/lake/silver/station_status",
                    pd.DataFrame({"ingested_ts": seen, "ingest_lag_s": lag}))
    write_deltalake(f"{tmp_path}/lake/bronze/events", pd.DataFrame({
        "topic": metrics.STATUS_TOPIC, "kafka_ts": seen,
        "bronze_ingest_ts": seen + pd.Timedelta(seconds=15)}))
    write_deltalake(f"{tmp_path}/lake/gold/dq_gaps", pd.DataFrame({
        "gap_start": [seen[120]], "gap_end": [seen[121]], "duration_s": [8 * 3600.0]}))

    m = metrics.compute()
    assert m["span_h"] == pytest.approx(12) and m["up_h"] == pytest.approx(4)
    assert m["events"] == 242 and m["source_all"]["events"] == 242
    assert m["source_steady"]["events"] == 242 - 11 - 11  # 10 min warm-up after startup and the gap
    assert m["source_steady"]["p95_s"] == 20.0
    assert m["pickup_steady"]["p50_s"] == 15.0
    metrics.main()


def test_metrics_without_data(empty_lake, capsys):
    metrics.main()
    assert "No data yet" in capsys.readouterr().out


def test_spark_pause_is_listed_and_kept_out_of_steady_state(tmp_path, monkeypatch):
    """The producer never stops; Spark is down from minute 60 to 120 and then catches up."""
    monkeypatch.setenv("DATA_ROOT", str(tmp_path))
    t0 = pd.Timestamp("2026-12-20 06:00", tz="UTC")
    kafka = pd.Series(pd.date_range(t0, periods=240, freq="1min")).astype("datetime64[us, UTC]")
    batch = kafka + pd.Timedelta("15s")
    batch[60:120] = t0 + pd.Timedelta("120min")
    write_deltalake(f"{tmp_path}/lake/silver/station_status",
                    pd.DataFrame({"ingested_ts": kafka, "ingest_lag_s": 20.0}))
    write_deltalake(f"{tmp_path}/lake/bronze/events", pd.DataFrame({
        "topic": metrics.STATUS_TOPIC, "kafka_ts": kafka, "bronze_ingest_ts": batch}))

    m = metrics.compute()
    assert len(m["pauses"]) == 1 and m["pauses"].iloc[0]["events"] == 60
    assert m["pickup_all"]["p95_s"] > 2000
    assert m["pickup_steady"]["p95_s"] == 15.0
    assert m["pickup_steady"]["events"] == 240 - 11 - 71


def test_slow_batches_stay_in_steady_state():
    """Batches start every minute but events wait 20 min: that is real latency, not a pause."""
    kafka = pd.Series(pd.date_range("2026-12-20 06:00", periods=60, freq="1min", tz="UTC"))
    assert len(metrics.spark_pauses(kafka, kafka + pd.Timedelta("20min"))) <= 1  # only the first batch
