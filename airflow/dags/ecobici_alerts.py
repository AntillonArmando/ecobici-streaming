"""Alertas a Discord o Slack mediante webhook (variable de entorno ALERT_WEBHOOK_URL).

Sin webhook configurado, las alertas solo quedan en el log de la tarea.
"""

from __future__ import annotations

import json
import logging
import os
import urllib.request

log = logging.getLogger(__name__)


def format_dq_alert(summary: dict) -> str:
    lines = [f"🚨 ECOBICI · calidad de datos: {len(summary['critical_failed'])} check(s) crítico(s) fallaron"]
    for c in summary["critical_failed"]:
        obs = c["observed"]
        obs_txt = "sin dato" if obs is None else f"{obs:,.0f}"
        lines.append(f"• {c['check_name']}: observado {obs_txt} (umbral {c['threshold']:,.0f})")
        gaps = c.get("details", {}).get("gaps")
        if gaps:
            g = gaps[0]
            lines.append(f"   hueco de {g['minutes']} min: {g['start']} → {g['end']} UTC")
    if summary["warnings"]:
        lines.append("Advertencias: " + ", ".join(w["check_name"] for w in summary["warnings"]))
    return "\n".join(lines)


def send(text: str) -> bool:
    url = os.getenv("ALERT_WEBHOOK_URL", "").strip()
    log.warning("ALERTA:\n%s", text)
    if not url:
        return False
    # Discord usa "content"; Slack usa "text"
    payload = {"content": text} if "discord" in url else {"text": text}
    req = urllib.request.Request(url, data=json.dumps(payload).encode(),
                                 headers={"Content-Type": "application/json",
                                          "User-Agent": "ecobici-airflow"})
    try:
        with urllib.request.urlopen(req, timeout=10) as r:
            return 200 <= r.status < 300
    except Exception as exc:  # una alerta fallida no debe tumbar el DAG
        log.error("No se pudo enviar la alerta: %s", exc)
        return False


def on_failure(context) -> None:
    """Callback de falla de cualquier tarea: un solo mensaje, con el motivo."""
    ti = context.get("ti") or context.get("task_instance")
    exc = context.get("exception")
    text = str(exc) if exc else ""
    if not text.startswith("🚨"):  # falla inesperada (no un check de calidad)
        text = f"❌ Airflow: falló {ti.dag_id}.{ti.task_id} (intento {ti.try_number})\n{text[:800]}"
    send(text)
