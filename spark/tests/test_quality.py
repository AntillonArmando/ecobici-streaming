import json
from datetime import datetime, timedelta

import pytest
from pyspark.sql import SparkSession

from ecobici_spark import quality, schemas

NOW = datetime(2026, 12, 20, 18, 0, 0)  # naive UTC, as Spark returns them


@pytest.fixture(scope="module")
def spark():
    s = (SparkSession.builder.master("local[1]").appName("dq-tests")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "1")
         .config("spark.ui.enabled", "false").getOrCreate())
    yield s


def hb_kafka(spark, beats):
    """beats: list of (datetime, status, feed_age_s, error)."""
    rows = [(json.dumps({"ts": int((t - datetime(1970, 1, 1)).total_seconds() * 1000), "status": st,
                         "received": 677, "published": 1, "feed_age_s": age, "error": err}),)
            for t, st, age, err in beats]
    return spark.createDataFrame(rows, "value string")


def every(start, end, step_s=30, status="ok", age=8.0):
    out, t = [], start
    while t <= end:
        out.append((t, status, age, None))
        t += timedelta(seconds=step_s)
    return out


def silver(spark, rows):
    return spark.createDataFrame(rows, schemas.SILVER_STATUS)


def current(spark, rows):
    return spark.createDataFrame(rows, schemas.GOLD_CURRENT)


def srow(sid, bikes, docks, ts):
    return (sid, bikes, 0, 0, docks, 0, 1, 1, 1, ts, ts, 5.0, f"e{sid}{ts}", ts.date())


def crow(sid, name, bikes, docks, cap, ts, renting=1):
    return (sid, name, 19.4, -99.1, cap, bikes, 0, docks, 1, renting, 1, ts, ts)


def run(spark, beats, silver_rows=None, current_rows=None, kafka_max=NOW, bronze_max=NOW, dlq=0):
    hb = quality.parse_heartbeats(hb_kafka(spark, beats))
    gaps = quality.find_gaps(hb, 300)
    res = quality.evaluate(
        now=NOW, heartbeats=hb, gaps=gaps, kafka_status_max_ts=kafka_max,
        bronze_max_kafka_ts=bronze_max,
        silver_recent=silver(spark, silver_rows or [srow("1", 3, 4, NOW)]),
        current=current(spark, current_rows or [crow("1", "One", 3, 4, 10, NOW)]),
        dlq_count=dlq,
    )
    return {r.check_name: r for r in res}


def test_everything_healthy_passes(spark):
    r = run(spark, every(NOW - timedelta(hours=3), NOW))
    assert all(c.passed for c in r.values()), {k: v for k, v in r.items() if not v.passed}
    assert len(r) == 11


def test_overnight_gap(spark):
    """The producer froze for 9 h (the PC went to sleep) and then resumed."""
    beats = (every(NOW - timedelta(hours=10), NOW - timedelta(hours=9, minutes=59))
             + every(NOW - timedelta(minutes=50), NOW))
    hb = quality.parse_heartbeats(hb_kafka(spark, beats))
    gaps = quality.find_gaps(hb, 300).collect()
    assert len(gaps) == 1
    assert gaps[0]["duration_s"] == pytest.approx(9 * 3600 + 9 * 60 - 30, abs=60)
    # the gap ended 50 min ago, inside the 2 h window: the critical check fails
    r = run(spark, beats)
    assert not r["ingest_gaps"].passed
    assert r["ingest_gaps"].details["gaps"][0]["minutes"] > 500


def test_old_gap_does_not_alert_again(spark):
    beats = every(NOW - timedelta(hours=20), NOW - timedelta(hours=12)) + every(NOW - timedelta(hours=5), NOW)
    r = run(spark, beats)
    assert r["ingest_gaps"].passed  # already recorded back then, does not alert every hour


def test_producer_down(spark):
    r = run(spark, every(NOW - timedelta(hours=2), NOW - timedelta(minutes=10)))
    assert not r["producer_alive"].passed
    assert r["producer_alive"].observed == pytest.approx(600)


def test_no_heartbeats(spark):
    r = run(spark, [])
    assert not r["producer_alive"].passed and r["producer_alive"].observed is None
    assert not r["source_freshness"].passed


def test_errors_and_stale_feed(spark):
    beats = (every(NOW - timedelta(minutes=59), NOW - timedelta(minutes=30))
             + [(NOW - timedelta(minutes=29) + timedelta(seconds=30 * i), "error", None, "Timeout")
                for i in range(40)]
             + [(NOW, "ok", 900.0, None)])
    r = run(spark, beats)
    assert not r["producer_errors"].passed and r["producer_errors"].details["last_error"] == "Timeout"
    assert not r["source_freshness"].passed and r["source_freshness"].observed == 900.0


def test_spark_stuck(spark):
    r = run(spark, every(NOW - timedelta(hours=1), NOW), bronze_max=NOW - timedelta(minutes=25))
    assert not r["lake_lag"].passed and r["lake_lag"].observed == pytest.approx(1500)


def test_duplicates_and_invalid_values(spark):
    t = NOW - timedelta(minutes=5)
    rows = [srow("1", 3, 4, t), srow("1", 3, 4, t), srow("2", -1, 4, t)]
    r = run(spark, every(NOW - timedelta(hours=1), NOW), silver_rows=rows)
    assert r["silver_duplicates"].observed == 1
    assert r["silver_invalid_values"].observed == 1


def test_problem_stations(spark):
    rows = [
        crow("1", "Ok", 5, 5, 10, NOW),
        crow("2", "Over capacity", 20, 10, 15, NOW),
        crow("3", None, 2, 2, 4, NOW),                                   # no catalog entry
        crow("4", "Stale", 1, 1, 2, datetime(2026, 11, 26, 9, 0)),       # silent since November
        crow("5", "Closed", 0, 0, 2, datetime(2026, 11, 1), renting=0), # inactive: not counted
    ]
    r = run(spark, every(NOW - timedelta(hours=1), NOW), current_rows=rows, dlq=3)
    assert r["capacity_mismatch"].details["stations"] == ["2"]
    assert r["orphan_stations"].details["stations"] == ["3"]
    assert r["stale_stations"].observed == 1 and r["stale_stations"].passed  # 1 <= 10
    assert r["stale_stations"].details["stations"][0]["name"] == "Stale"
    assert not r["dlq_messages"].passed


def test_to_rows_serializes(spark):
    r = run(spark, every(NOW - timedelta(hours=1), NOW))
    rows = quality.to_rows(list(r.values()), "run-1", NOW)
    df = spark.createDataFrame(rows, quality.DQ_RESULTS)
    assert df.count() == 11
    assert json.loads(df.where("check_name = 'producer_alive'").first()["details"])["last_heartbeat"]
    s = quality.summarize(list(r.values()))
    assert s["passed"] == 11 and not s["critical_failed"]


def test_recorded_gap_does_not_alert_again(spark):
    beats = every(NOW - timedelta(hours=3), NOW - timedelta(hours=1)) + every(NOW - timedelta(minutes=30), NOW)
    hb = quality.parse_heartbeats(hb_kafka(spark, beats))
    gaps = quality.find_gaps(hb, 300)
    assert gaps.count() == 1
    # first run: nothing recorded yet, so the gap is new
    assert quality.unseen_gaps(gaps, None).count() == 1
    # next run: the gap is already in gold/dq_gaps
    known = gaps.select("gap_start")
    assert quality.unseen_gaps(gaps, known).count() == 0


def test_producer_silence_is_never_negative(spark):
    beats = every(NOW - timedelta(hours=1), NOW + timedelta(seconds=80))  # arrived during the check
    r = run(spark, beats)
    assert r["producer_alive"].observed == 0.0 and r["producer_alive"].passed
