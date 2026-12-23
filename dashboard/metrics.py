"""Pipeline metrics from the Delta tables: volume and latency (p50 / p95).

    docker compose exec dashboard python metrics.py

Two latencies are reported:
  source -> producer   from last_reported (set by ECOBICI) to when the producer saw it.
                       Includes how often ECOBICI refreshes its feed and the polling interval.
  Kafka -> Spark       from the Kafka timestamp to the start of the bronze micro-batch.

After an outage, the first poll and the first micro-batches work through a backlog, so
their latency measures the outage and not the pipeline. Both numbers are shown: every
event, and steady state. Steady state leaves out the first minutes after startup and after
each producer gap and, for Spark, the pauses in which no micro-batch started while events
were waiting in Kafka. Every pause is listed, so nothing is left out silently. Slow batches
are not pauses: they stay in the numbers.
"""

from __future__ import annotations

import os

import pandas as pd

from data import TZ, _path, _read

WARMUP = pd.Timedelta("10min")
MAX_PAUSE_S = 300  # same threshold as the ingest_gaps check
STATUS_TOPIC = os.getenv("TOPIC_STATION_STATUS", "ecobici.station_status.v1")


def steady(ts: pd.Series, gap_ends: pd.Series) -> pd.Series:
    """True for timestamps outside the warm-up after startup and after each gap."""
    ok = ts > ts.min() + WARMUP
    for end in gap_ends:
        ok &= ~ts.between(end, end + WARMUP)
    return ok


def spark_pauses(kafka: pd.Series, batch: pd.Series) -> pd.DataFrame:
    """Periods over MAX_PAUSE_S with no micro-batch start while events were waiting."""
    batches = (pd.DataFrame({"start": kafka, "end": batch}).groupby("end")
               .agg(start=("start", "min"), events=("start", "size")).reset_index().sort_values("end"))
    # The wait starts at the previous batch or, if the producer was down too, at the first event
    previous = batches["end"].shift()
    batches["start"] = batches["start"].mask(previous > batches["start"], previous)
    batches["hours"] = (batches["end"] - batches["start"]).dt.total_seconds() / 3600
    return batches.loc[batches["hours"] * 3600 > MAX_PAUSE_S, ["start", "end", "hours", "events"]]


def summary(seconds: pd.Series) -> dict[str, float]:
    s = seconds.dropna()
    return {"events": len(s), "p50_s": round(s.quantile(0.5), 1), "p95_s": round(s.quantile(0.95), 1)}


def compute() -> dict | None:
    silver = _read(_path("silver", "station_status"), columns=["ingested_ts", "ingest_lag_s"])
    bronze = _read(_path("bronze", "events"), columns=["topic", "kafka_ts", "bronze_ingest_ts"])
    if silver.empty or bronze.empty:
        return None
    gaps = _read(_path("gold", "dq_gaps"))
    ends = pd.Series(dtype="datetime64[ns, UTC]") if gaps.empty else pd.to_datetime(gaps["gap_end"], utc=True)

    seen = pd.to_datetime(silver["ingested_ts"], utc=True)
    bronze = bronze[bronze["topic"] == STATUS_TOPIC]
    kafka = pd.to_datetime(bronze["kafka_ts"], utc=True)
    batch = pd.to_datetime(bronze["bronze_ingest_ts"], utc=True)
    pickup = (batch - kafka).dt.total_seconds()
    pauses = spark_pauses(kafka, batch)
    running = steady(kafka, ends)
    for p in pauses.itertuples():
        running &= ~kafka.between(p.start, p.end + WARMUP)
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
        "pickup_steady": summary(pickup[running]),
        "pauses": pauses,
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
    print(f"\nSpark pauses over {MAX_PAUSE_S // 60} min with events waiting: {len(m['pauses'])}")
    for p in m["pauses"].itertuples():
        print(f"  {p.start.tz_convert(TZ):%m-%d %H:%M} to {p.end.tz_convert(TZ):%m-%d %H:%M}"
              f"  {p.hours:>5.1f} h  {p.events:>7,} events in the first batch")
    print(f"\n{'Latency':<34}{'events':>10}{'p50 s':>10}{'p95 s':>10}")
    for label, key in [("source -> producer, all", "source_all"),
                       ("source -> producer, steady state", "source_steady"),
                       ("Kafka -> Spark, all", "pickup_all"),
                       ("Kafka -> Spark, steady state", "pickup_steady")]:
        s = m[key]
        print(f"{label:<34}{s['events']:>10,}{s['p50_s']:>10,.1f}{s['p95_s']:>10,.1f}")


if __name__ == "__main__":
    main()
