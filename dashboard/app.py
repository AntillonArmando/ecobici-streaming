"""Dashboard en vivo de ECOBICI. Lee las tablas gold de Delta Lake."""

from __future__ import annotations


import pandas as pd
import pydeck as pdk
import streamlit as st

import data

st.set_page_config(page_title="ECOBICI en vivo", page_icon="🚲", layout="wide")

COLORS = {  # RGB por estado de la estación
    "disponible": [34, 139, 94],
    "vacía": [214, 69, 65],
    "llena": [91, 80, 196],
    "fuera de servicio": [150, 150, 150],
}

st.title("ECOBICI en vivo")
st.caption("Streaming GBFS → Redpanda → Spark Structured Streaming → Delta Lake (gold)")

hours = st.sidebar.select_slider("Ventana de la serie de tiempo", options=[3, 6, 12, 24, 48, 72], value=24,
                                 format_func=lambda h: f"{h} h")
refresh = st.sidebar.select_slider("Actualizar cada", options=[15, 30, 60, 120], value=30,
                                   format_func=lambda s: f"{s} s")


@st.fragment(run_every=refresh)
def live() -> None:
    current = data.load_current()
    if current.empty:
        st.info("Todavía no hay datos en gold. Spark tarda uno o dos minutos en procesar el primer lote.")
        return

    now = pd.Timestamp.now(tz=data.TZ)  # hora real en CDMX (el contenedor corre en UTC)
    freshest = current["last_reported_ts"].max()
    active = current[current["status"] != "fuera de servicio"]

    c1, c2, c3, c4, c5 = st.columns(5)
    c1.metric("Bicis disponibles", f"{int(active['num_bikes_available'].sum()):,}")
    c2.metric("Anclajes libres", f"{int(active['num_docks_available'].sum()):,}")
    c3.metric("Estaciones vacías", int((current["status"] == "vacía").sum()))
    c4.metric("Estaciones llenas", int((current["status"] == "llena").sum()))
    lag = (now - freshest).total_seconds()
    c5.metric("Dato más reciente", f"hace {int(lag // 60)} min" if lag >= 60 else f"hace {int(lag)} s")

    left, right = st.columns([3, 2])

    with left:
        st.subheader("Mapa de estaciones")
        geo = current.dropna(subset=["lat", "lon"]).copy()
        geo["color"] = geo["status"].map(COLORS)
        geo["radius"] = 45 + geo["num_bikes_available"].clip(upper=40) * 4
        geo["hora"] = geo["last_reported_ts"].dt.strftime("%H:%M:%S")
        st.pydeck_chart(pdk.Deck(
            # Carto no necesita token (Mapbox sí)
            map_provider="carto",
            map_style=pdk.map_styles.CARTO_LIGHT,
            initial_view_state=pdk.ViewState(latitude=geo["lat"].median(),
                                             longitude=geo["lon"].median(), zoom=12.3),
            layers=[pdk.Layer("ScatterplotLayer", data=geo, get_position="[lon, lat]",
                              get_fill_color="color", get_radius="radius", opacity=0.75,
                              pickable=True)],
            tooltip={"text": "{name}\n{num_bikes_available} bicis · {num_docks_available} anclajes\n"
                             "{status} · {hora}"},
        ), height=520)
        st.caption("🟢 disponible · 🔴 vacía · 🟣 llena · ⚪ fuera de servicio — tamaño = bicis")

    with right:
        st.subheader(f"Sistema, últimas {hours} h")
        ts = data.load_timeseries(hours)
        if ts.empty:
            st.caption("Aún no hay snapshots.")
        else:
            st.line_chart(ts.set_index("as_of_ts")[["bikes_available"]].rename(
                columns={"bikes_available": "Bicis disponibles"}), height=220, color="#228b5e")
            st.line_chart(ts.set_index("as_of_ts")[["stations_empty", "stations_full"]].rename(
                columns={"stations_empty": "Vacías", "stations_full": "Llenas"}), height=220,
                color=["#5b50c4", "#d64541"])  # orden alfabético: Llenas, Vacías

    a, b = st.columns(2)
    with a:
        st.subheader("Más activas (últimas 3 h)")
        act = data.load_activity(3)
        if act.empty:
            st.caption("Las ventanas de 15 min se publican cuando cierran (watermark de 1 h).")
        else:
            top = (act.groupby("station_id", as_index=False)
                   .agg(cambios=("n_updates", "sum"), rango_bicis=("bikes_range", "max"))
                   .merge(current[["station_id", "name"]], on="station_id", how="left")
                   .sort_values("cambios", ascending=False).head(10))
            st.dataframe(top[["name", "cambios", "rango_bicis"]], hide_index=True,
                         use_container_width=True,
                         column_config={"name": "Estación", "cambios": "Cambios",
                                        "rango_bicis": "Rango de bicis"})
    with b:
        st.subheader("Vacías ahora")
        empty = current[current["status"] == "vacía"].sort_values("last_reported_ts")
        st.dataframe(empty[["name", "num_docks_available", "last_reported_ts"]], hide_index=True,
                     use_container_width=True,
                     column_config={"name": "Estación", "num_docks_available": "Anclajes",
                                    "last_reported_ts": st.column_config.DatetimeColumn(
                                        "Desde", format="HH:mm")})

    st.caption(f"Actualizado {now:%H:%M:%S} · {len(current)} estaciones")


CHECK_LABELS = {
    "producer_alive": "Productor vivo",
    "producer_errors": "Errores del productor (1 h)",
    "ingest_gaps": "Huecos de ingesta (2 h)",
    "source_freshness": "Frescura del feed ECOBICI",
    "lake_lag": "Retraso Kafka → lake",
    "silver_duplicates": "Duplicados en silver",
    "silver_invalid_values": "Valores inválidos en silver",
    "capacity_mismatch": "Bicis + anclajes > capacidad",
    "orphan_stations": "Estaciones sin catálogo",
    "stale_stations": "Estaciones activas sin reportar 24 h",
    "dlq_messages": "Mensajes en la DLQ (24 h)",
}


@st.fragment(run_every=60)
def quality() -> None:
    latest = data.load_dq_latest()
    if latest.empty:
        st.info("Todavía no hay corridas de calidad. El DAG `ecobici_data_quality` de Airflow "
                "corre en el minuto 5 de cada hora; también puedes dispararlo a mano en "
                "http://localhost:8090.")
        return

    run_ts = latest["run_ts"].iloc[0]
    crit = latest[(~latest["passed"]) & (latest["severity"] == "critical")]
    warn = latest[(~latest["passed"]) & (latest["severity"] == "warning")]
    k1, k2, k3, k4 = st.columns(4)
    k1.metric("Última corrida", f"{run_ts:%d/%m %H:%M}")
    k2.metric("Checks OK", f"{int(latest['passed'].sum())}/{len(latest)}")
    k3.metric("Críticos fallando", len(crit))
    k4.metric("Advertencias", len(warn))

    def estado(r):
        if r["passed"]:
            return "✅ OK"
        return "❌ Crítico" if r["severity"] == "critical" else "⚠️ Advertencia"

    view = latest.assign(
        Estado=latest.apply(estado, axis=1),
        Check=latest["check_name"].map(CHECK_LABELS).fillna(latest["check_name"]),
    )[["Estado", "Check", "observed", "threshold", "details"]]
    st.dataframe(view, hide_index=True, use_container_width=True, height=36 * (len(view) + 1) + 3,
                 column_config={"observed": st.column_config.NumberColumn("Observado", format="%.1f"),
                                "threshold": st.column_config.NumberColumn("Umbral", format="%.0f"),
                                "details": st.column_config.TextColumn("Detalle", width="large")})

    g, h = st.columns(2)
    with g:
        st.subheader("Huecos de ingesta detectados")
        gaps = data.load_gaps()
        if gaps.empty:
            st.caption("Sin huecos registrados. 🎉")
        else:
            st.dataframe(gaps[["gap_start", "gap_end", "minutos"]], hide_index=True,
                         use_container_width=True,
                         column_config={
                             "gap_start": st.column_config.DatetimeColumn("Desde", format="DD MMM HH:mm"),
                             "gap_end": st.column_config.DatetimeColumn("Hasta", format="DD MMM HH:mm"),
                             "minutos": st.column_config.NumberColumn("Minutos", format="%.1f")})
    with h:
        st.subheader("Fallas en las últimas 48 h")
        hist = data.load_dq_history(48)
        fails = hist[~hist["passed"]] if not hist.empty else hist
        if fails.empty:
            st.caption("Ningún check ha fallado.")
        else:
            counts = (fails["check_name"].map(CHECK_LABELS).fillna(fails["check_name"])
                      .value_counts().rename("Corridas con falla"))
            st.bar_chart(counts, horizontal=True, color="#d64541")


tab_live, tab_dq = st.tabs(["🚲 En vivo", "🩺 Calidad de datos"])
with tab_live:
    live()
with tab_dq:
    quality()
