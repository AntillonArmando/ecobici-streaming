"""Pipeline metrics from the Delta tables: volume and latency (p50 / p95).

    docker compose exec dashboard python metrics.py

Two latencies are reported:
  source -> producer   from last_reported (set by ECOBICI) to when the producer saw it.
                       Includes how often ECOBICI refreshes its feed and the polling interval.
  Kafka -> Spark       from the Kafka timestamp to the start of the bronze micro-batch.

After an outage, the first poll and the first micro-batches work through a backlog, so
their latency measures the outage and not the pipeline. Both numbers are shown: every
event, and steady state (without the first minutes after startup and after each gap).
"""

from __future__ import annotations

import os

import pandas as pd

from data import TZ, _path, _read

WARMUP = pd.Timedelta(minutes=10)
STATUS_TOPIC = os.getenv("TOPIC_STATION_STATUS", "ecobici.station_status.v1")


def steady(ts: pd.Series, gap_ends: pd.Series) -> pd.Series:
    """True for timestamps outside the warm-up after startup and after each gap."""
    ok = ts > ts.min() + WARMUP
    for end in gap_ends:
        ok &= ~ts.between(end, end + WARMUP)
    return ok


def summary(seconds: pd.Series) -> dict[str, float]:
    s = seconds.dropna()
    return {"events": len(s), "p50_s": round(s.quantile(0.5), 1), "p95_s": round(s.quantile(0.95), 1)}


def compute() -> dict | None:
    silver = _read(_path("silver", "station_status"), columns=["ingested_ts", "ingest_lag_s"])
    bronze = _read(_path("bronze", "events"), columns=["topic", "kafka_ts", "bronze_ingest_ts"])
    if silver.empty or bronze.empty:
        return None
    gaps = _read(_path("gold", "dq_gaps"))

    seen = pd.to_datetime(silver["ingested_ts"], utc=True)
    bronze = bronze[bronze["topic"] == STATUS_TOPIC]
    kafka = pd.to_datetime(bronze["kafka_ts"], utc=True)
    pickup = (pd.to_datetime(bronze["bronze_ingest_ts"], utc=True) - kafka).dt.total_seconds()
    ends = pd.Series(dtype="datetime64[ns, UTC]") if gaps.empty else pd.to_datetime(gaps["gap_end"], utc=True)
    down_h = 0.0 if gaps.empty else gaps["duration_s"].sum() / 3600

    span_h = (seen.max() - seen.min()).total_seconds() / 3600
    up_h = max(span_h - down_h, 0.0)
    ok = steady(seen, ends)
    return {
        "first": seen.min(), "last": seen.max(), "span_h": span_h, "up_h": up_h,
        "events": len(silver),
        "events_per_up_hour": len(silver) / up_h if up_h else float("nan"),
        "per_day": seen.dt.tz_convert(TZ).dt.date.value_counts().sort_index(),
        "source_all": summary(silver["ingest_lag_s"]),
        "source_steady": summary(silver.loc[ok, "ingest_lag_s"]),
        "pickup_all": summary(pickup),
        "pickup_steady": summary(pickup[steady(kafka, ends)]),
    }


def main() -> None:
    m = compute()
    if m is None:
        print("No data yet.")
        return
    print(f"Period: {m['first'].tz_convert(TZ):%Y-%m-%d %H:%M} to {m['last'].tz_convert(TZ):%Y-%m-%d %H:%M} "
          f"({m['span_h']:.1f} h, {m['up_h']:.1f} h running)")
    print(f"Unique status events: {m['events']:,} ({m['events_per_up_hour']:,.0f} per hour running)")
    print("\nEvents per day (Mexico City; days with outages are partial)")
    for day, n in m["per_day"].items():
        print(f"  {day}  {n:>9,}")
    print(f"\n{'Latency':<34}{'events':>10}{'p50 s':>10}{'p95 s':>10}")
    for label, key in [("source -> producer, all", "source_all"),
                       ("source -> producer, steady state", "source_steady"),
                       ("Kafka -> Spark, all", "pickup_all"),
                       ("Kafka -> Spark, steady state", "pickup_steady")]:
        s = m[key]
        print(f"{label:<34}{s['events']:>10,}{s['p50_s']:>10,.1f}{s['p95_s']:>10,.1f}")


if __name__ == "__main__":
    main()
