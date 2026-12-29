<h1 align="center">ECOBICI Streaming</h1>

<p align="center">
  Real-time data pipeline for Mexico City's public bike-share system, built on its live GBFS feed.
</p>

<p align="center">
  <a href="https://github.com/AntillonArmando/ecobici-streaming/actions/workflows/ci.yml"><img src="https://github.com/AntillonArmando/ecobici-streaming/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
  <img src="https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white" alt="Python">
  <img src="https://img.shields.io/badge/Spark-3.5-E25A1C?logo=apachespark&logoColor=white" alt="Spark">
  <img src="https://img.shields.io/badge/Delta%20Lake-3.2-003366" alt="Delta Lake">
  <img src="https://img.shields.io/badge/Redpanda-Kafka%20API-E2401B" alt="Redpanda">
  <img src="https://img.shields.io/badge/Airflow-3.4-017CEE?logo=apacheairflow&logoColor=white" alt="Airflow">
  <img src="https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white" alt="Docker">
  <img src="https://img.shields.io/badge/License-MIT-green" alt="License">
</p>

A real-time data pipeline for Mexico City's public bike-share system (ECOBICI), built on its public [GBFS](https://gbfs.org/) feed. A Python producer polls the feed every 30 seconds and publishes station changes to Kafka (Redpanda). Spark Structured Streaming processes them into a Delta Lake lakehouse (bronze, silver and gold layers). Apache Airflow runs hourly data quality checks and daily table maintenance, and a Streamlit dashboard shows the current state of the system.

Stack: Python, Redpanda (Kafka API), Spark 3.5 Structured Streaming, Delta Lake 3.2, Apache Airflow 3.4, Streamlit, Docker Compose, GitHub Actions.

**Contents:** [Architecture](#architecture) · [Running it locally](#running-it-locally) · [Measured performance](#measured-performance) · [Kafka topics](#kafka-topics) · [Delta tables](#delta-tables) · [Data quality](#data-quality) · [Design decisions](#design-decisions) · [Testing](#testing) · [Lessons learned](#lessons-learned) · [Roadmap](#roadmap)

![Dashboard demo](docs/img/demo.gif)

## Screenshots

Live dashboard: about 677 stations colored by status, system-wide metrics and time series, all read from the gold tables.

![Live dashboard](docs/img/live-dashboard.jpg)

Data quality tab: the 11 hourly checks and the ingestion gaps they detected. All five gaps (25 minutes to 16 hours) are real; they happened when the laptop running the stack was off or asleep.

![Data quality](docs/img/data-quality.jpg)

Airflow: the hourly data quality DAG and the daily maintenance DAG. The failed runs are checks that caught those gaps, or runs that could not start while the laptop was asleep. None of them are pipeline errors.

![Airflow](docs/img/airflow.jpg)

## Architecture

```mermaid
%%{init: {"flowchart": {"nodeSpacing": 25, "rankSpacing": 45}}}%%
flowchart TB
    subgraph SRC[Source]
        A[ECOBICI GBFS feed]
    end

    subgraph ING[Ingestion]
        B[Python producer<br/>polls every 30 s]
        C[(Redpanda / Kafka<br/>status, information, dlq)]
        J[(heartbeat topic)]
    end

    subgraph LAKE[Delta Lake, written by Spark Structured Streaming]
        D[bronze/events<br/>raw JSON]
        F[silver/station_information<br/>SCD type 1]
        E[silver/station_status<br/>idempotent MERGE]
        G[gold/station_current<br/>gold/system_timeseries]
        H[gold/station_activity_15m<br/>windows + watermark]
        M[gold/dq_results<br/>gold/dq_gaps]
    end

    subgraph ORCH[Orchestration, Airflow 3.4]
        L[Hourly data quality checks]
        O[Daily OPTIMIZE + VACUUM]
    end

    subgraph OUT[Serving]
        I[Streamlit dashboard]
        N[Discord / Slack alert]
    end

    A --> B
    B --> C
    B -.-> J
    C --> D
    D --> F
    D --> E
    F -.-> G
    E --> G
    E --> H
    G --> I
    H --> I
    J -.-> L
    E -.-> L
    L --> M
    M --> I
    L -.->|critical failure| N
    O -.-> LAKE

    classDef source fill:#ffffff,stroke:#9ca3af,color:#111827
    classDef ingest fill:#dbeafe,stroke:#2563eb,color:#1e3a8a
    classDef bronze fill:#f6dcc6,stroke:#b4632d,color:#5a2d0c
    classDef silver fill:#e2e8f0,stroke:#64748b,color:#1e293b
    classDef gold fill:#fde68a,stroke:#b45309,color:#78350f
    classDef orch fill:#ede9fe,stroke:#7c3aed,color:#4c1d95
    classDef serve fill:#dcfce7,stroke:#16a34a,color:#14532d
    classDef alert fill:#fee2e2,stroke:#dc2626,color:#7f1d1d

    class A source
    class B,C,J ingest
    class D bronze
    class E,F silver
    class G,H,M gold
    class L,O orch
    class I serve
    class N alert

    style SRC fill:#f9fafb,stroke:#d1d5db,color:#374151
    style ING fill:#eff6ff,stroke:#93c5fd,color:#1e3a8a
    style LAKE fill:#fffbeb,stroke:#fcd34d,color:#78350f
    style ORCH fill:#f5f3ff,stroke:#c4b5fd,color:#4c1d95
    style OUT fill:#f0fdf4,stroke:#86efac,color:#14532d
```

Blue is ingestion, bronze/silver/gold are the Delta Lake layers, purple is orchestration, green is the serving layer and red is alerting. Dashed lines are side flows (heartbeats, quality checks, maintenance).

| Component | Technology |
|---|---|
| Message broker | Redpanda (Kafka-compatible) |
| Producer | Python 3.12, `confluent-kafka`, `requests` |
| Stream processing | Spark 3.5 Structured Streaming (PySpark), RocksDB state store |
| Storage | Delta Lake 3.2, medallion layout (bronze, silver, gold) |
| Dashboard | Streamlit and pydeck, reading Delta tables with `deltalake` (delta-rs) instead of Spark |
| Orchestration | Apache Airflow 3.4 (TaskFlow API, `airflow standalone`, LocalExecutor) |
| Local runtime | Docker Compose |

## Running it locally

Requirements: Docker Desktop (Windows or macOS) or Docker Engine with Compose v2.

The configuration is tuned for a machine with 8 GB of RAM. The stack peaks at about 4.5 GB while the hourly quality check runs. On Windows with WSL 2, Docker only gets half of the RAM by default, so copy `wslconfig.example` to `C:\Users\<user>\.wslconfig` (5 GB plus 4 GB of swap) and run `wsl --shutdown`.

| Service | Approx. memory |
|---|---|
| Redpanda | 0.8 GB |
| Spark Structured Streaming (1 GB driver) | 1.3 GB |
| Airflow standalone | 0.9 GB |
| Quality check (short-lived JVM, once per hour) | 1 GB |
| Producer, Redpanda Console, dashboard | 0.4 GB |

```bash
cp .env.example .env
docker compose up -d --build   # the first build downloads Java, Spark and the connector JARs
docker compose ps
```

Once the stack is running, these UIs are available on the same machine:

| Service | Address |
|---|---|
| Dashboard | `localhost:8501` |
| Spark UI (Structured Streaming tab) | `localhost:4040` |
| Redpanda Console | `localhost:8080` |
| Airflow | `localhost:8090` |

Useful logs:

```bash
docker compose logs -f producer --tail 20
docker compose logs -f spark --tail 50
```

Volume and latency (p50 / p95), computed from the Delta tables:

```bash
docker compose exec dashboard python metrics.py
```

Spark starts from the earliest Kafka offset, so on the first run it processes everything the producer has already collected and then continues in real time.

## Measured performance

Output of [`dashboard/metrics.py`](dashboard/metrics.py) on December 22, 2026, over the first 70 hours of the project:

| Metric | Value |
|---|---|
| Unique status events | 101,317 |
| Volume while running | about 3,300 events per hour |
| ECOBICI feed to producer, steady state | p50 20.4 s, p95 54.7 s |
| Kafka to Spark micro-batch, steady state | p50 7.8 s, p95 37.6 s |
| Time running | 30.6 of 70.2 hours (44%) |

- The first latency includes how often ECOBICI refreshes its feed and the 30-second polling interval. The second runs until the bronze micro-batch starts (30-second trigger); it does not include writing silver and gold.
- Steady state leaves out the backlog after an outage. For Kafka to Spark it covers 81,909 of 102,001 events. Counting everything, p50 is 8.1 s but p95 is 4,907 s (82 minutes).
- That tail comes from three pauses. The longest, 12.7 hours, is data the producer collected before the Spark job existed. In the other two (1.4 and 4.1 hours) no micro-batch started.
- The stack runs on a laptop, so it stops when the laptop does. That 44% is the main reason for moving it to the cloud in phase 4.

## Kafka topics

| Topic | Key | Retention | Content |
|---|---|---|---|
| `ecobici.station_status.v1` | `station_id` | 7 days | One event per station status change |
| `ecobici.station_information.v1` | `station_id` | compacted | Station catalog (name, coordinates, capacity) |
| `ecobici.dlq.v1` | none | 14 days | Records that failed validation, with the reason |
| `ecobici.heartbeat.v1` | `producer` | 30 days | One heartbeat per polling cycle: counts, feed age, errors |

Example event:

```json
{
  "event_id": "5b0e...",
  "event_type": "station_status",
  "schema_version": 1,
  "source": "ecobici-gbfs",
  "event_time": 1766206790,
  "feed_last_updated": 1766206800,
  "ingested_at": 1766206801234,
  "payload": { "station_id": "1", "num_bikes_available": 7, "num_docks_available": 12 }
}
```

## Delta tables

| Layer | Table | Write mode | Content |
|---|---|---|---|
| bronze | `events` | append, partitioned by `ingest_date` | Kafka messages as received (topic, offset, JSON) |
| silver | `station_status` | insert-only MERGE, partitioned by `event_date` | One typed, deduplicated row per status change |
| silver | `station_information` | MERGE (SCD type 1) | Station catalog |
| gold | `station_current` | MERGE | Latest state per station joined with its catalog (feeds the map) |
| gold | `system_timeseries` | append | System-wide metrics per micro-batch |
| gold | `station_activity_15m` | append (windows) | Changes, min/max bikes and ingestion lag per station every 15 minutes |
| gold | `dq_results`, `dq_gaps` | append / MERGE | Data quality results and detected ingestion gaps |

## Data quality

The `ecobici_data_quality` DAG runs at minute 5 of every hour and evaluates 11 checks. Results are written to `gold/dq_results` and shown in the dashboard.

| Check | Severity | What it detects |
|---|---|---|
| `producer_alive` | critical | No producer heartbeat for more than 3 minutes |
| `ingest_gaps` | critical | New gaps of more than 5 minutes between heartbeats |
| `lake_lag` | critical | Kafka is more than 10 minutes ahead of bronze (Spark is stuck) |
| `silver_duplicates` | critical | Duplicate keys in silver (should always be 0) |
| `silver_invalid_values` | critical | Null or negative counts |
| `producer_errors` | warning | More than 20% of polling cycles failed in the last hour |
| `source_freshness` | warning | The ECOBICI feed has not updated in more than 5 minutes |
| `capacity_mismatch` | warning | Bikes plus docks exceed station capacity |
| `orphan_stations` | warning | Stations with status but no catalog entry |
| `stale_stations` | warning | Active stations that have not reported in 24 hours |
| `dlq_messages` | warning | Messages in the dead-letter queue in the last 24 hours |

The producer only publishes changes, so a lack of status messages cannot tell "nothing changed" (common at night) apart from "the producer was not running". The heartbeat topic resolves that. Each detected gap is stored once in `gold/dq_gaps` (MERGE on `gap_start`), and only gaps not seen before can fail the critical check, so a single outage produces a single alert.

When a critical check fails, the task fails and a callback sends one message with the details to a Discord or Slack webhook, configured with `ALERT_WEBHOOK_URL` in `.env`. Without a webhook the alert goes to the task log.

The `ecobici_maintenance` DAG runs OPTIMIZE to compact the small files left by streaming writes, then VACUUM with a 7-day retention. Partitions still being written by the stream are excluded to avoid concurrency conflicts.

## Design decisions

Ingestion

- Events are keyed by `station_id`, so all events for a station land in the same partition and keep their order.
- The producer compares `last_reported` with the last value it saw and only publishes changes. The feed returns every station on every request, so this removes most of the volume.
- A change counts as seen only after Kafka confirms delivery. If delivery fails, the next cycle sends the station's latest state again, so an outage of the broker does not silently drop a change.
- Idempotent producer (`enable.idempotence`, `acks=all`), and a dead-letter queue so bad records never stop the pipeline.
- Feed URLs come from GBFS auto-discovery (versions 1.x, 2.x and 3.0) and are rediscovered on failure. The producer respects the feed's `ttl` and retries with exponential backoff.

Processing

- Each medallion layer is its own streaming query reading the previous Delta table, with its own checkpoint, so layers can be restarted or reprocessed independently.
- Silver is idempotent: when the producer restarts it republishes all stations, and an insert-only MERGE on `(station_id, last_reported_ts)` drops the duplicates without keeping state in Spark. An explicit `event_date` predicate keeps the MERGE limited to the partitions in each batch.
- Windows use event time (`last_reported`), not processing time. A 1-hour watermark bounds the state; anything later than that is still kept in silver.
- `station_current` only moves forward: a late event never overwrites a newer state.
- `foreachBatch` is at-least-once, so every write inside it is idempotent. The MERGE targets are idempotent by key; the one append (`system_timeseries`) uses `txnAppId`/`txnVersion`, so if Spark retries a micro-batch, Delta ignores the repeated write.
- Boolean flags such as `is_installed` are read as strings and normalized, because GBFS versions encode them differently (`1`/`0` or `true`/`false`).
- The dashboard reads the gold tables with delta-rs, starts in seconds and mounts the lake read-only.
- Containers run as non-root users, and connector JARs are downloaded at build time so startup does not depend on Maven Central.

## Testing

48 tests run on every push with GitHub Actions:

```bash
cd producer && python -m pytest -q                              # 16 tests: GBFS discovery, validation, DLQ, deduplication, delivery failures, heartbeat
cd spark && python -m pytest -q                                 # 21 tests: transformations and quality checks (Java 17+)
cd airflow && PYTHONPATH=dags:tests/stub python -m pytest -q    # 3 tests: DAG loading and alert formatting
cd dashboard && python -m pytest -q                             # 8 tests: metrics, rendering with and without data, in UTC and Mexico City time
```

Spark transformations and quality checks are written as pure functions over DataFrames, so they are tested in batch with in-memory data, without Kafka or Delta. The quality checks are tested against scenarios that actually happened: a 9-hour gap, stations that stopped reporting weeks ago, a stalled Spark job, and a heartbeat arriving while the check itself was running. Every bug found while running the pipeline on real data has a regression test. The DAGs were also run end to end with `airflow dags test`, using a Spark stub and a local webhook.

## Lessons learned

**A build that looked like a network problem.** The Airflow image build hung for hours on `apt-get` and later on a plain `mkdir`, which does not touch the network. The real cause was memory: on an 8 GB laptop, Docker on WSL 2 had 3.5 GB and the running containers were already using 2.76 GB, leaving too little to start the temporary build containers. Giving Docker 5 GB plus swap and lowering the memory settings of Spark, Redpanda and Airflow fixed it, and the whole stack now fits in about 4.5 GB.

**Duplicates after producer restarts.** The producer keeps the last-seen state of each station in memory, so after a restart it republishes all 677 stations. Making silver idempotent with an insert-only MERGE solved this without adding state to Spark.

**Telling "no changes" from "not running".** Because only changes are published, silence at night was ambiguous. Adding a heartbeat made it possible to detect real outages, and the pipeline has since caught five of them.

**Real data the fixtures did not cover.** Stations reporting 0 bikes and 0 docks crashed the dashboard with a division by zero, and the freshness metric was off by 6 hours because the container runs in UTC. Both are fixed and covered by tests.

**Scheduling on a laptop.** The nightly maintenance run never started because the laptop was asleep at that hour, and each outage triggered several alerts. Maintenance now runs in the afternoon and each gap alerts once. Running the stack in the cloud, planned for phase 4, removes the underlying problem.

## Roadmap

- [x] Phase 1: GBFS ingestion into Redpanda
- [x] Phase 2: Spark Structured Streaming into Delta Lake (bronze, silver, gold) and dashboard
- [x] Phase 3: data quality checks, alerting and table maintenance with Airflow 3
- [ ] Phase 4: deployment to Azure with Terraform, Key Vault and Checkov in CI
- [ ] Phase 5: availability forecasting per station and hour

## Data source

ECOBICI public GBFS feed: `https://gbfs.mex.lyftbikes.com/gbfs/gbfs.json`, listed in the [official GBFS systems catalog](https://github.com/MobilityData/gbfs/blob/master/systems.csv).

## License

Code under the [MIT License](LICENSE). The ECOBICI data belongs to its publisher.
