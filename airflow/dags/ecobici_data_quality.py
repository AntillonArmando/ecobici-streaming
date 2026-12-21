"""Checks de calidad de datos cada hora.

Los resultados se guardan en gold/dq_results (los ve el dashboard). Si falla un
check crítico, la tarea falla y se manda una alerta con el detalle.
"""

from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.sdk import dag, task
from airflow.sdk.exceptions import AirflowFailException

from ecobici_alerts import format_dq_alert, on_failure

TZ = pendulum.timezone("America/Mexico_City")


@dag(
    dag_id="ecobici_data_quality",
    schedule="5 * * * *",  # minuto 5 de cada hora
    start_date=pendulum.datetime(2026, 12, 20, tz=TZ),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=20),
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2),
                  "on_failure_callback": on_failure},
    tags=["ecobici", "data-quality"],
    doc_md=__doc__,
)
def ecobici_data_quality():

    @task
    def run_checks() -> dict:
        # Import dentro de la tarea: el dag-processor no carga Spark al parsear el DAG
        from ecobici_spark.tasks import data_quality

        return data_quality()

    @task(retries=0)  # un check que falla no se arregla reintentando
    def evaluate(summary: dict) -> dict:
        print(f"{summary['passed']}/{summary['total']} checks pasaron")
        for w in summary["warnings"]:
            print(f"ADVERTENCIA {w['check_name']}: observado={w['observed']} umbral={w['threshold']}")
        if summary["critical_failed"]:
            raise AirflowFailException(format_dq_alert(summary))
        return summary

    evaluate(run_checks())


ecobici_data_quality()
