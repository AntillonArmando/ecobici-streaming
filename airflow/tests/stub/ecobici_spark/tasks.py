"""Stub de ecobici_spark.tasks para probar los DAGs sin Spark."""
import os


def data_quality():
    gap = {"check_name": "ingest_gaps", "severity": "critical", "passed": False, "observed": 32940.0,
           "threshold": 300.0, "details": {"gaps": [{"start": "2026-12-20 07:31:18",
                                                     "end": "2026-12-20 16:30:16", "minutes": 549.0}]}}
    warn = {"check_name": "stale_stations", "severity": "warning", "passed": False, "observed": 4.0,
            "threshold": 10.0, "details": {}}
    if os.getenv("DQ_STUB") == "fail":
        return {"critical_failed": [gap], "warnings": [warn], "passed": 9, "total": 11}
    return {"critical_failed": [], "warnings": [warn], "passed": 10, "total": 11}


def optimize():
    return {"before": {"bronze_events": {"files": 2900, "mb": 41.0}},
            "after": {"bronze_events": {"files": 3, "mb": 40.2}}, "optimize": {}}


def vacuum(retain_hours=168):
    return ["/data/lake/bronze/events"]
