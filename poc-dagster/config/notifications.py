"""Sensor de notification en cas d'echec de run Dagster.

Ce sensor surveille les runs et envoie une notification quand un run echoue.
Par defaut, il log l'echec. Pour envoyer un email ou un webhook,
configurez les variables d'environnement correspondantes.
"""

import json
import os
import datetime

import requests

from dagster import (
    RunFailureSensorContext,
    run_failure_sensor,
)


def _send_webhook_notification(message: str, webhook_url: str) -> bool:
    """Envoie une notification via webhook (Slack, Discord, ntfy, etc.)."""
    try:
        # Format compatible Slack / Discord / generique
        payload = {
            "text": message,  # Slack
            "content": message,  # Discord
        }
        response = requests.post(
            webhook_url,
            json=payload,
            timeout=10,
        )
        return response.status_code < 400
    except Exception:
        return False


def _save_failure_log(message: str, log_dir: str = "output/failures") -> str:
    """Sauvegarde l'echec dans un fichier JSON local."""
    os.makedirs(log_dir, exist_ok=True)
    timestamp = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
    filepath = os.path.join(log_dir, f"failure_{timestamp}.json")
    with open(filepath, "w", encoding="utf-8") as f:
        json.dump(
            {
                "timestamp": datetime.datetime.now().isoformat(),
                "message": message,
            },
            f,
            indent=2,
            ensure_ascii=False,
        )
    return filepath


@run_failure_sensor(
    name="on_failure_sensor",
    description=(
        "Detecte les echecs de run et envoie une notification. "
        "Configure NOTIFY_WEBHOOK_URL pour recevoir des alertes via webhook."
    ),
)
def on_failure_sensor(context: RunFailureSensorContext):
    """Sensor declenche a chaque echec de run.

    Variables d'environnement optionnelles :
      - NOTIFY_WEBHOOK_URL : URL du webhook (Slack, Discord, ntfy, etc.)
    """
    run = context.dagster_run
    error = context.failure_event.message if context.failure_event else "Erreur inconnue"

    message = (
        f"[DAGSTER] Echec du run\n"
        f"  Job     : {run.job_name}\n"
        f"  Run ID  : {run.run_id}\n"
        f"  Erreur  : {error}\n"
        f"  Date    : {datetime.datetime.now().isoformat()}"
    )

    context.log.error(message)

    # Toujours sauvegarder localement
    filepath = _save_failure_log(message)
    context.log.info(f"Echec enregistre dans : {filepath}")

    # Webhook optionnel
    webhook_url = os.environ.get("NOTIFY_WEBHOOK_URL")
    if webhook_url:
        success = _send_webhook_notification(message, webhook_url)
        if success:
            context.log.info("Notification webhook envoyee")
        else:
            context.log.warning("Echec de l'envoi de la notification webhook")
    else:
        context.log.info(
            "Pas de webhook configure. "
            "Definissez NOTIFY_WEBHOOK_URL pour activer les alertes."
        )
