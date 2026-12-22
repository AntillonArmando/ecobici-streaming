from pathlib import Path

from streamlit.testing.v1 import AppTest

import data

APP = str(Path(__file__).parents[1] / "app.py")


def test_zero_capacity_stations_do_not_crash_and_are_out_of_service(lake):
    cur = data.load_current(lake)
    assert cur["fill_ratio"].dtype == "float64"
    assert (cur.loc[0:2, "status"] == "out of service").all()
    assert cur.loc[4, "name"] == "Station 5"  # no catalog entry: fallback name


def test_times_are_in_mexico_city_timezone(lake):
    cur = data.load_current(lake)
    assert str(cur["last_reported_ts"].dt.tz) == "America/Mexico_City"


def test_dashboard_renders_with_data(lake):
    at = AppTest.from_file(APP, default_timeout=60).run()
    assert not at.exception, [e.value for e in at.exception]
    labels = [m.label for m in at.metric]
    assert "Bikes available" in labels and "Critical failures" in labels
    assert [t.label for t in at.tabs] == ["Live", "Data quality"]
    # the newest sample record is under 10 min old: the metric must not be shifted by the timezone
    fresh = next(m.value for m in at.metric if m.label == "Latest update")
    assert "min" not in fresh or int(fresh.split()[0]) < 15


def test_dashboard_without_data_shows_notice(empty_lake):
    at = AppTest.from_file(APP, default_timeout=60).run()
    assert not at.exception
    assert any("No data in the gold layer yet" in i.value for i in at.info)
