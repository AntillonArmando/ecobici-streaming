import json
from datetime import date, datetime, timezone

import pytest
from pyspark.sql import SparkSession

from ecobici_spark import transforms

STATUS = "ecobici.station_status.v1"
INFO = "ecobici.station_information.v1"
T0 = 1797742800  # 2026-12-20 05:00:00 UTC


@pytest.fixture(scope="session")
def spark():
    s = (SparkSession.builder.master("local[1]").appName("tests")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "1")
         .config("spark.ui.enabled", "false")
         .getOrCreate())
    yield s
    s.stop()


def status_event(sid, bikes, docks, last_reported, **extra):
    payload = {"station_id": sid, "num_bikes_available": bikes, "num_docks_available": docks,
               "is_installed": 1, "is_renting": 1, "is_returning": 1,
               "last_reported": last_reported, **extra}
    return json.dumps({"event_id": f"e-{sid}-{last_reported}", "event_type": "station_status",
                       "schema_version": 1, "source": "test", "event_time": last_reported,
                       "feed_last_updated": last_reported + 5,
                       "ingested_at": (last_reported + 7) * 1000, "payload": payload})


def info_event(sid, name, lat, lon, cap, feed_ts):
    return json.dumps({"event_id": f"i-{sid}", "event_type": "station_information",
                       "schema_version": 1, "source": "test", "event_time": feed_ts,
                       "feed_last_updated": feed_ts, "ingested_at": feed_ts * 1000,
                       "payload": {"station_id": sid, "name": name, "lat": lat, "lon": lon,
                                   "capacity": cap}})


def bronze(spark, rows):
    """rows: lista de (topic, value_json)."""
    ts = datetime.fromtimestamp(T0, tz=timezone.utc)
    data = [(t, 0, i, ts, None, v) for i, (t, v) in enumerate(rows)]
    kafka = spark.createDataFrame(
        data, "topic string, partition int, offset long, timestamp timestamp, key string, value string"
    )
    return transforms.kafka_to_bronze(kafka)


# --- bronze ------------------------------------------------------------------

def test_bronze_conserva_json_crudo_y_particion(spark):
    df = bronze(spark, [(STATUS, status_event("1", 5, 10, T0))]).collect()[0]
    assert json.loads(df.value)["payload"]["station_id"] == "1"
    assert df.ingest_date == date(2026, 12, 20)


# --- silver status -----------------------------------------------------------

def test_silver_status_parsea_y_calcula_lag(spark):
    out = transforms.bronze_to_silver_status(
        bronze(spark, [(STATUS, status_event("1", 5, 10, T0))]), STATUS
    ).collect()
    assert len(out) == 1
    r = out[0]
    assert (r.station_id, r.num_bikes_available, r.num_docks_available) == ("1", 5, 10)
    assert r.last_reported_ts == datetime(2026, 12, 20, 5, 0, 0)
    assert r.ingest_lag_s == pytest.approx(7.0)
    assert r.event_date == date(2026, 12, 20)
    assert (r.is_installed, r.is_renting, r.is_returning) == (1, 1, 1)


def test_silver_status_acepta_banderas_booleanas(spark):
    ev = status_event("2", 1, 1, T0, is_installed=True, is_renting=False, is_returning="1")
    r = transforms.bronze_to_silver_status(bronze(spark, [(STATUS, ev)]), STATUS).collect()[0]
    assert (r.is_installed, r.is_renting, r.is_returning) == (1, 0, 1)


def test_silver_status_descarta_json_roto_y_otro_topic(spark):
    rows = [
        (STATUS, "{esto no es json"),
        (STATUS, json.dumps({"payload": {"num_bikes_available": 3}})),  # sin station_id
        (INFO, info_event("9", "x", 19.4, -99.1, 10, T0)),
        (STATUS, status_event("3", 2, 8, T0)),
    ]
    out = transforms.bronze_to_silver_status(bronze(spark, rows), STATUS).collect()
    assert [r.station_id for r in out] == ["3"]


def test_station_id_numerico_se_lee_como_string(spark):
    ev = json.loads(status_event("x", 1, 1, T0))
    ev["payload"]["station_id"] = 42
    r = transforms.bronze_to_silver_status(bronze(spark, [(STATUS, json.dumps(ev))]), STATUS).collect()
    assert r[0].station_id == "42"


# --- silver information -------------------------------------------------------

def test_silver_information_y_latest_per_key(spark):
    rows = [
        (INFO, info_event("1", "Viejo nombre", 19.43, -99.16, 20, T0)),
        (INFO, info_event("1", "Nuevo nombre", 19.43, -99.16, 22, T0 + 3600)),
        (INFO, info_event("2", "Otra", 19.40, -99.17, 15, T0)),
    ]
    info = transforms.bronze_to_silver_information(bronze(spark, rows), INFO)
    latest = {r.station_id: r for r in transforms.latest_per_key(info, "station_id",
                                                                  "feed_last_updated_ts").collect()}
    assert latest["1"].name == "Nuevo nombre" and latest["1"].capacity == 22
    assert len(latest) == 2


# --- gold --------------------------------------------------------------------

def _silver(spark, events):
    return transforms.bronze_to_silver_status(bronze(spark, [(STATUS, e) for e in events]), STATUS)


def test_current_state_y_snapshot(spark):
    status = _silver(spark, [
        status_event("1", 5, 10, T0),
        status_event("1", 0, 15, T0 + 60),   # más reciente: vacía
        status_event("2", 7, 0, T0 + 30),    # llena
        status_event("3", 3, 3, T0 + 10, is_renting=0),  # inactiva
    ])
    info = transforms.bronze_to_silver_information(
        bronze(spark, [(INFO, info_event("1", "Uno", 19.4, -99.1, 15, T0))]), INFO)
    latest = transforms.latest_per_key(status, "station_id", "last_reported_ts")
    current = transforms.to_current_state(latest, info)

    rows = {r.station_id: r for r in current.collect()}
    assert rows["1"].num_bikes_available == 0 and rows["1"].name == "Uno"
    assert rows["2"].name is None  # sin catálogo todavía: left join

    snap = transforms.system_snapshot(current).collect()[0]
    assert snap.stations_total == 3
    assert snap.stations_active == 2
    assert snap.stations_empty == 1
    assert snap.stations_full == 1
    assert snap.bikes_available == 10
    assert snap.as_of_ts == datetime(2026, 12, 20, 5, 1, 0)


def test_activity_por_ventana_de_15_min(spark):
    status = _silver(spark, [
        status_event("1", 5, 10, T0),
        status_event("1", 2, 13, T0 + 300),
        status_event("1", 8, 7, T0 + 600),
        status_event("1", 8, 7, T0 + 900),   # ya cae en la siguiente ventana
        status_event("2", 1, 1, T0 + 100),
    ])
    out = transforms.station_activity(status, "15 minutes", None).orderBy("station_id", "window_start")
    rows = [(r.station_id, r.window_start.strftime("%H:%M"), r.n_updates, r.min_bikes,
             r.max_bikes, r.bikes_range) for r in out.collect()]
    assert rows == [
        ("1", "05:00", 3, 2, 8, 6),
        ("1", "05:15", 1, 8, 8, 0),
        ("2", "05:00", 1, 1, 1, 0),
    ]


def test_activity_con_watermark_es_valido_en_streaming(spark, tmp_path):
    """La consulta con watermark debe poder correr como stream en modo append."""
    src = tmp_path / "in"
    src.mkdir()
    status = _silver(spark, [status_event("1", 5, 10, T0), status_event("1", 6, 9, T0 + 3 * 3600)])
    status.write.parquet(str(src / "batch1"))
    stream = spark.readStream.schema(status.schema).parquet(str(src / "batch1"))
    q = (transforms.station_activity(stream, "15 minutes", "1 hour").writeStream
         .format("memory").queryName("act").outputMode("append")
         .option("checkpointLocation", str(tmp_path / "chk")).trigger(availableNow=True).start())
    q.awaitTermination()
    # Primer micro-batch fija el watermark; la ventana de las 05:00 ya cerró y sale.
    got = spark.sql("select station_id, n_updates from act").collect()
    assert all(r.station_id == "1" for r in got)
