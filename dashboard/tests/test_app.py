from pathlib import Path

from streamlit.testing.v1 import AppTest

import data

APP = str(Path(__file__).parents[1] / "app.py")


def test_estaciones_en_cero_no_truenan_y_salen_fuera_de_servicio(lake):
    cur = data.load_current(lake)
    assert cur["fill_ratio"].dtype == "float64"
    assert (cur.loc[0:2, "status"] == "fuera de servicio").all()
    assert cur.loc[4, "name"] == "Estación 5"  # sin catálogo: nombre de respaldo


def test_horas_en_zona_de_cdmx(lake):
    cur = data.load_current(lake)
    assert str(cur["last_reported_ts"].dt.tz) == "America/Mexico_City"


def test_dashboard_renderiza_con_datos(lake):
    at = AppTest.from_file(APP, default_timeout=60).run()
    assert not at.exception, [e.value for e in at.exception]
    labels = [m.label for m in at.metric]
    assert "Bicis disponibles" in labels and "Críticos fallando" in labels
    assert [t.label for t in at.tabs] == ["🚲 En vivo", "🩺 Calidad de datos"]
    # el dato más reciente tiene < 10 min: la métrica no debe venir desfasada por zona horaria
    fresh = next(m.value for m in at.metric if m.label == "Dato más reciente")
    assert "min" not in fresh or int(fresh.split()[1]) < 15


def test_dashboard_sin_datos_muestra_aviso(empty_lake):
    at = AppTest.from_file(APP, default_timeout=60).run()
    assert not at.exception
    assert any("Todavía no hay datos" in i.value for i in at.info)
