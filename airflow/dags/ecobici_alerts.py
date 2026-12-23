"""Discord or Slack alerts through a webhook (ALERT_WEBHOOK_URL environment variable).

Without a webhook, alerts only go to the task log.
"""

from __future__ import annotations

import json
import logging
import os
import urllib.request

log = logging.getLogger(__name__)


def format_dq_alert(summary: dict) -> str:
    lines = [f"🚨 ECOBICI data quality: {len(summary['critical_failed'])} critical check(s) failed"]
    for c in summary["critical_failed"]:
        obs = c["observed"]
        obs_txt = "no data" if obs is None else f"{obs:,.0f}"
        lines.append(f"• {c['check_name']}: observed {obs_txt} (threshold {c['threshold']:,.0f})")
        gaps = c.get("details", {}).get("gaps")
        if gaps:
            g = gaps[0]
            lines.append(f"   {g['minutes']} min gap: {g['start']} → {g['end']} UTC")
    if summary["warnings"]:
        lines.append("Warnings: " + ", ".join(w["check_name"] for w in summary["warnings"]))
    return "\n".join(lines)


def send(text: str) -> bool:
    url = os.getenv("ALERT_WEBHOOK_URL", "").strip()
    log.warning("ALERT:\n%s", text)
    if not url:
        return False
    # Discord expects "content"; Slack expects "text"
    payload = {"content": text} if "discord" in url else {"text": text}
    req = urllib.request.Request(url, data=json.dumps(payload).encode(),
                                 headers={"Content-Type": "application/json",
                                          "User-Agent": "ecobici-airflow"})
    try:
        with urllib.request.urlopen(req, timeout=10) as r:
            return 200 <= r.status < 300
    except Exception as exc:  # a failed alert must not bring the DAG down
        log.error("Could not send the alert: %s", exc)
        return False


def on_failure(context) -> None:
    """Failure callback for any task: a single message with the reason."""
    ti = context.get("ti") or context.get("task_instance")
    exc = context.get("exception")
    text = str(exc) if exc else ""
    if not text.startswith("🚨"):  # unexpected failure (not a quality check)
        text = f"❌ Airflow: {ti.dag_id}.{ti.task_id} failed (attempt {ti.try_number})\n{text[:800]}"
    send(text)
