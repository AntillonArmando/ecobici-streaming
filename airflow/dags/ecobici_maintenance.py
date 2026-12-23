"""Daily lake maintenance: OPTIMIZE (compacts small files) and VACUUM.

Runs at 14:30: on a laptop that sleeps at night, a 3:30 am run would never
start. In the cloud (phase 4) it can move back to off-peak hours.
"""

from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.sdk import dag, task

from ecobici_alerts import on_failure

TZ = pendulum.timezone("America/Mexico_City")


@dag(
    dag_id="ecobici_maintenance",
    schedule="30 14 * * *",  # 2:30 pm Mexico City time
    start_date=pendulum.datetime(2026, 12, 20, tz=TZ),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=1),
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5),
                  "on_failure_callback": on_failure},
    tags=["ecobici", "maintenance"],
    doc_md=__doc__,
)
def ecobici_maintenance():

    @task
    def optimize() -> dict:
        from ecobici_spark.tasks import optimize as run

        result = run()
        for table, b in result["before"].items():
            a = result["after"].get(table, {})
            print(f"{table}: {b['files']} → {a.get('files')} files ({b['mb']} MB)")
        return result

    @task
    def vacuum() -> list[str]:
        from ecobici_spark.tasks import vacuum as run

        return run(retain_hours=168)

    optimize() >> vacuum()


ecobici_maintenance()
