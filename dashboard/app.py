"""ECOBICI live dashboard. Reads the gold Delta Lake tables."""

from __future__ import annotations

import pandas as pd
import pydeck as pdk
import streamlit as st

import data

st.set_page_config(page_title="ECOBICI live", layout="wide")

COLORS = {  # RGB per station status
    "available": [34, 139, 94],
    "empty": [214, 69, 65],
    "full": [91, 80, 196],
    "out of service": [150, 150, 150],
}

st.title("ECOBICI live")
st.caption("GBFS feed, Redpanda, Spark Structured Streaming and Delta Lake (gold layer)")

hours = st.sidebar.select_slider("Time series window", options=[3, 6, 12, 24, 48, 72], value=24,
                                 format_func=lambda h: f"{h} h")
refresh = st.sidebar.select_slider("Refresh every", options=[15, 30, 60, 120], value=30,
                                   format_func=lambda s: f"{s} s")


def ago(seconds: float) -> str:
    if seconds < 60:
        return f"{int(seconds)} s ago"
    if seconds < 3600:
        return f"{int(seconds // 60)} min ago"
    if seconds < 86400:
        return f"{int(seconds // 3600)} h ago"
    return f"{int(seconds // 86400)} d ago"


@st.fragment(run_every=refresh)
def live() -> None:
    current = data.load_current()
    if current.empty:
        st.info("No data in the gold layer yet. Spark needs a minute or two to process the first batch.")
        return

    now = pd.Timestamp.now(tz=data.TZ)  # actual Mexico City time (the container runs in UTC)
    freshest = current["last_reported_ts"].max()
    active = current[current["status"] != "out of service"]

    c1, c2, c3, c4, c5 = st.columns(5)
    c1.metric("Bikes available", f"{int(active['num_bikes_available'].sum()):,}")
    c2.metric("Free docks", f"{int(active['num_docks_available'].sum()):,}")
    c3.metric("Empty stations", int((current["status"] == "empty").sum()))
    c4.metric("Full stations", int((current["status"] == "full").sum()))
    c5.metric("Latest update", ago((now - freshest).total_seconds()))

    left, right = st.columns([3, 2])

    with left:
        st.subheader("Station map")
        geo = current.dropna(subset=["lat", "lon"]).copy()
        geo["color"] = geo["status"].map(COLORS)
        geo["radius"] = 45 + geo["num_bikes_available"].clip(upper=40) * 4
        geo["time"] = geo["last_reported_ts"].dt.strftime("%H:%M:%S")
        st.pydeck_chart(pdk.Deck(
            # Carto basemaps need no token (Mapbox does)
            map_provider="carto",
            map_style=pdk.map_styles.CARTO_LIGHT,
            initial_view_state=pdk.ViewState(latitude=geo["lat"].median(),
                                             longitude=geo["lon"].median(), zoom=12.3),
            layers=[pdk.Layer("ScatterplotLayer", data=geo, get_position="[lon, lat]",
                              get_fill_color="color", get_radius="radius", opacity=0.75,
                              pickable=True)],
            tooltip={"text": "{name}\n{num_bikes_available} bikes, {num_docks_available} docks\n"
                             "{status}, reported {time}"},
        ), height=520)
        st.caption(":green[Available] · :red[Empty] · :violet[Full] · :gray[Out of service]. "
                   "Circle size shows bikes available.")

    with right:
        st.subheader(f"System, last {hours} h")
        ts = data.load_timeseries(hours)
        if ts.empty:
            st.caption("No snapshots yet.")
        else:
            st.line_chart(ts.set_index("as_of_ts")[["bikes_available"]].rename(
                columns={"bikes_available": "Bikes available"}), height=220, color="#228b5e")
            st.line_chart(ts.set_index("as_of_ts")[["stations_empty", "stations_full"]].rename(
                columns={"stations_empty": "Empty", "stations_full": "Full"}), height=220,
                color=["#d64541", "#5b50c4"])  # Streamlit sorts columns alphabetically: Empty, Full

    a, b = st.columns(2)
    with a:
        st.subheader("Most active stations (last 3 h)")
        act = data.load_activity(3)
        if act.empty:
            st.caption("15-minute windows are published once they close (1-hour watermark).")
        else:
            top = (act.groupby("station_id", as_index=False)
                   .agg(changes=("n_updates", "sum"), bike_range=("bikes_range", "max"))
                   .merge(current[["station_id", "name"]], on="station_id", how="left")
                   .sort_values("changes", ascending=False).head(10))
            st.dataframe(top[["name", "changes", "bike_range"]], hide_index=True,
                         use_container_width=True,
                         column_config={"name": "Station", "changes": "Changes",
                                        "bike_range": "Bike range"})
    with b:
        st.subheader("Empty right now")
        empty = current[current["status"] == "empty"].sort_values("last_reported_ts")
        st.dataframe(empty[["name", "num_docks_available", "last_reported_ts"]], hide_index=True,
                     use_container_width=True,
                     column_config={"name": "Station", "num_docks_available": "Docks",
                                    "last_reported_ts": st.column_config.DatetimeColumn(
                                        "Since", format="HH:mm")})

    st.caption(f"Updated {now:%H:%M:%S} Mexico City time · {len(current)} stations")


CHECK_LABELS = {
    "producer_alive": "Producer alive",
    "producer_errors": "Producer errors (1 h)",
    "ingest_gaps": "Ingestion gaps (new)",
    "source_freshness": "ECOBICI feed freshness",
    "lake_lag": "Kafka to lake lag",
    "silver_duplicates": "Duplicates in silver",
    "silver_invalid_values": "Invalid values in silver",
    "capacity_mismatch": "Bikes + docks over capacity",
    "orphan_stations": "Stations without catalog",
    "stale_stations": "Active stations silent for 24 h",
    "dlq_messages": "Dead-letter queue messages (24 h)",
}


@st.fragment(run_every=60)
def quality() -> None:
    latest = data.load_dq_latest()
    if latest.empty:
        st.info("No data quality runs yet. The `ecobici_data_quality` Airflow DAG runs at minute 5 "
                "of every hour, and can also be triggered manually from the Airflow UI.")
        return

    run_ts = latest["run_ts"].iloc[0]
    crit = latest[(~latest["passed"]) & (latest["severity"] == "critical")]
    warn = latest[(~latest["passed"]) & (latest["severity"] == "warning")]
    k1, k2, k3, k4 = st.columns(4)
    k1.metric("Last run", f"{run_ts:%b %d %H:%M}")
    k2.metric("Checks passing", f"{int(latest['passed'].sum())}/{len(latest)}")
    k3.metric("Critical failures", len(crit))
    k4.metric("Warnings", len(warn))

    def status(r):
        if r["passed"]:
            return "OK"
        return "Critical" if r["severity"] == "critical" else "Warning"

    view = latest.assign(
        Status=latest.apply(status, axis=1),
        Check=latest["check_name"].map(CHECK_LABELS).fillna(latest["check_name"]),
    )[["Status", "Check", "observed", "threshold", "details"]]
    st.dataframe(view, hide_index=True, use_container_width=True, height=36 * (len(view) + 1) + 3,
                 column_config={"observed": st.column_config.NumberColumn("Observed", format="%.1f"),
                                "threshold": st.column_config.NumberColumn("Threshold", format="%.0f"),
                                "details": st.column_config.TextColumn("Details", width="large")})

    g, h = st.columns(2)
    with g:
        st.subheader("Detected ingestion gaps")
        gaps = data.load_gaps()
        if gaps.empty:
            st.caption("No gaps recorded.")
        else:
            st.dataframe(gaps[["gap_start", "gap_end", "minutes"]], hide_index=True,
                         use_container_width=True,
                         column_config={
                             "gap_start": st.column_config.DatetimeColumn("From", format="MMM DD HH:mm"),
                             "gap_end": st.column_config.DatetimeColumn("To", format="MMM DD HH:mm"),
                             "minutes": st.column_config.NumberColumn("Minutes", format="%.1f")})
    with h:
        st.subheader("Failures in the last 48 h")
        hist = data.load_dq_history(48)
        fails = hist[~hist["passed"]] if not hist.empty else hist
        if fails.empty:
            st.caption("No check has failed.")
        else:
            counts = (fails["check_name"].map(CHECK_LABELS).fillna(fails["check_name"])
                      .value_counts().rename("Failed runs"))
            st.bar_chart(counts, horizontal=True, color="#d64541")


tab_live, tab_dq = st.tabs(["Live", "Data quality"])
with tab_live:
    live()
with tab_dq:
    quality()
