"""
Exemple de configuration de notifications Prefect.

Ce script montre comment configurer des notifications en cas d'echec de flow.
Deux approches sont presentees :
  1. Webhook generique (Slack, Discord, ntfy, etc.)
  2. Notification par email via SMTP

Usage :
    python config/notification_webhook.py
"""

from __future__ import annotations

import os
import json
import smtplib
from email.mime.text import MIMEText

import requests
from prefect import flow, task, get_run_logger
from prefect.states import Failed


# ---------------------------------------------------------------------------
# Approche 1 : Webhook (Slack, Discord, ntfy, Gotify, etc.)
# ---------------------------------------------------------------------------

WEBHOOK_URL = os.environ.get("NOTIFICATION_WEBHOOK_URL", "")


def send_webhook_notification(flow_name: str, error: str) -> None:
    """Envoie une notification via webhook HTTP POST."""
    if not WEBHOOK_URL:
        print("[notification] NOTIFICATION_WEBHOOK_URL non defini, notification ignoree")
        return

    payload = {
        "text": f"[Prefect] Flow '{flow_name}' a echoue : {error}",
        # Format Slack-compatible, adaptable pour d'autres services
        "username": "Prefect Bot",
    }

    try:
        resp = requests.post(
            WEBHOOK_URL,
            json=payload,
            timeout=10,
        )
        resp.raise_for_status()
        print(f"[notification] Webhook envoye avec succes ({resp.status_code})")
    except Exception as e:
        print(f"[notification] Erreur webhook : {e}")


# ---------------------------------------------------------------------------
# Approche 2 : Email SMTP
# ---------------------------------------------------------------------------

def send_email_notification(
    flow_name: str,
    error: str,
    smtp_host: str | None = None,
    smtp_port: int = 587,
    smtp_user: str | None = None,
    smtp_pass: str | None = None,
    to_email: str | None = None,
) -> None:
    """Envoie une notification par email SMTP."""
    smtp_host = smtp_host or os.environ.get("SMTP_HOST", "")
    smtp_user = smtp_user or os.environ.get("SMTP_USER", "")
    smtp_pass = smtp_pass or os.environ.get("SMTP_PASS", "")
    to_email = to_email or os.environ.get("NOTIFICATION_EMAIL", "")

    if not all([smtp_host, smtp_user, smtp_pass, to_email]):
        print("[notification] Configuration SMTP incomplete, notification ignoree")
        return

    msg = MIMEText(
        f"Le flow Prefect '{flow_name}' a echoue.\n\n"
        f"Erreur : {error}\n\n"
        f"Verifiez le dashboard Prefect pour plus de details."
    )
    msg["Subject"] = f"[Prefect] Echec du flow '{flow_name}'"
    msg["From"] = smtp_user
    msg["To"] = to_email

    try:
        with smtplib.SMTP(smtp_host, smtp_port) as server:
            server.starttls()
            server.login(smtp_user, smtp_pass)
            server.send_message(msg)
        print(f"[notification] Email envoye a {to_email}")
    except Exception as e:
        print(f"[notification] Erreur email : {e}")


# ---------------------------------------------------------------------------
# Hook de notification Prefect (on_failure)
# ---------------------------------------------------------------------------

def on_flow_failure(flow, flow_run, state):
    """Hook appele automatiquement quand un flow echoue."""
    error_msg = str(state.message) if state.message else "Erreur inconnue"
    flow_name = flow.name

    # Envoyer via les deux canaux
    send_webhook_notification(flow_name, error_msg)
    send_email_notification(flow_name, error_msg)


# ---------------------------------------------------------------------------
# Exemple : flow avec notification d'echec
# ---------------------------------------------------------------------------

@flow(
    name="demo-with-notification",
    on_failure=[on_flow_failure],
    log_prints=True,
)
def demo_flow_with_notification(should_fail: bool = False):
    """Flow de demo qui montre les notifications en cas d'echec."""
    print("Demarrage du flow de demo...")
    if should_fail:
        raise RuntimeError("Erreur volontaire pour tester les notifications")
    print("Flow termine avec succes !")
    return "OK"


if __name__ == "__main__":
    # Test : lancer avec should_fail=True pour tester les notifications
    # Assurez-vous d'avoir configure les variables d'environnement :
    #   NOTIFICATION_WEBHOOK_URL  (optionnel)
    #   SMTP_HOST, SMTP_USER, SMTP_PASS, NOTIFICATION_EMAIL  (optionnel)
    import sys

    fail = "--fail" in sys.argv
    print(f"Mode echec : {fail}")
    demo_flow_with_notification(should_fail=fail)
