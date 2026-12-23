"""Hourly data quality checks.

Results are stored in gold/dq_results (shown in the dashboard). If a critical
check fails, the task fails and an alert is sent with the details.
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
    schedule="5 * * * *",  # minute 5 of every hour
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
        # Imported inside the task so the dag-processor does not load Spark when parsing the DAG
        from ecobici_spark.tasks import data_quality

        return data_quality()

    @task(retries=0)  # retrying does not fix a failed check
    def evaluate(summary: dict) -> dict:
        print(f"{summary['passed']}/{summary['total']} checks passed")
        for w in summary["warnings"]:
            print(f"WARNING {w['check_name']}: observed={w['observed']} threshold={w['threshold']}")
        if summary["critical_failed"]:
            raise AirflowFailException(format_dq_alert(summary))
        return summary

    evaluate(run_checks())


ecobici_data_quality()
