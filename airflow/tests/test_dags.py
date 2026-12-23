import os
from pathlib import Path

DAGS = Path(__file__).parents[1] / "dags"


def test_dags_load_without_errors():
    from airflow.dag_processing.dagbag import DagBag

    bag = DagBag(dag_folder=str(DAGS))
    assert bag.import_errors == {}
    assert set(bag.dag_ids) == {"ecobici_data_quality", "ecobici_maintenance"}
    dq = bag.get_dag("ecobici_data_quality")
    assert [t.task_id for t in dq.tasks] == ["run_checks", "evaluate"]
    assert dq.catchup is False and dq.max_active_runs == 1


def test_alert_format():
    import sys
    sys.path.insert(0, str(DAGS))
    from ecobici_alerts import format_dq_alert

    msg = format_dq_alert({"critical_failed": [{"check_name": "lake_lag", "observed": None,
                                                "threshold": 600.0, "details": {}}],
                           "warnings": [{"check_name": "dlq_messages"}], "passed": 9, "total": 11})
    assert "lake_lag: observed no data (threshold 600)" in msg
    assert "dlq_messages" in msg and msg.startswith("🚨")


def test_send_without_webhook_does_not_fail(monkeypatch):
    import sys
    sys.path.insert(0, str(DAGS))
    from ecobici_alerts import send

    monkeypatch.delenv("ALERT_WEBHOOK_URL", raising=False)
    assert send("hello") is False
