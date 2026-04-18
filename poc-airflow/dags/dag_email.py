"""
DAG : Connexion IMAP a une boite mail, recupere les N derniers emails.

Sauvegarde le sujet, l'expediteur et la date en JSON.

Variables requises (via Airflow Variables ou env vars) :
  - IMAP_HOST : serveur IMAP (ex: imap.gmail.com)
  - IMAP_USER : adresse email
  - IMAP_PASS : mot de passe (ou mot de passe d'application)
"""

from __future__ import annotations

import email
import email.header
import imaplib
import json
import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.decorators import task
from airflow.models import Variable

OUTPUT_DIR = os.environ.get("AIRFLOW_ETL_OUTPUT", "/tmp/airflow_output")
DEFAULT_MAIL_COUNT = 10

default_args = {
    "owner": "etl-poc",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
}


def _get_imap_config() -> dict:
    """Recupere la config IMAP depuis les Variables Airflow ou les env vars.

    Airflow resout automatiquement les env vars prefixees AIRFLOW_VAR_
    quand on appelle Variable.get(). Donc AIRFLOW_VAR_IMAP_HOST est
    accessible via Variable.get("IMAP_HOST").
    """
    try:
        host = Variable.get("IMAP_HOST")
        user = Variable.get("IMAP_USER")
        password = Variable.get("IMAP_PASS")
    except KeyError:
        # Fallback sur les env vars directes
        host = os.environ.get("IMAP_HOST", "")
        user = os.environ.get("IMAP_USER", "")
        password = os.environ.get("IMAP_PASS", "")

    if not all([host, user, password]):
        raise ValueError(
            "Configuration IMAP manquante. Definir IMAP_HOST, IMAP_USER et IMAP_PASS "
            "via les Variables Airflow ou les variables d'environnement "
            "(prefixe AIRFLOW_VAR_)."
        )

    return {"host": host, "user": user, "password": password}


def _decode_header(raw_header: str | None) -> str:
    """Decode un en-tete MIME (sujet, expediteur)."""
    if raw_header is None:
        return ""
    decoded_parts = email.header.decode_header(raw_header)
    parts = []
    for part, charset in decoded_parts:
        if isinstance(part, bytes):
            parts.append(part.decode(charset or "utf-8", errors="replace"))
        else:
            parts.append(part)
    return " ".join(parts)


with DAG(
    dag_id="email_imap_reader",
    default_args=default_args,
    description="Lit les N derniers emails via IMAP et sauvegarde en JSON",
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["poc", "email", "imap"],
) as dag:

    @task()
    def fetch_emails(mail_count: int = DEFAULT_MAIL_COUNT) -> list[dict]:
        """Se connecte en IMAP et recupere les N derniers emails."""
        config = _get_imap_config()

        # Connexion IMAP SSL
        mail = imaplib.IMAP4_SSL(config["host"])
        try:
            mail.login(config["user"], config["password"])
            mail.select("INBOX", readonly=True)

            # Rechercher tous les messages
            status, data = mail.search(None, "ALL")
            if status != "OK":
                raise RuntimeError(f"Erreur recherche IMAP : {status}")

            message_ids = data[0].split()
            if not message_ids:
                print("Aucun email trouve dans la boite.")
                return []

            # Prendre les N derniers
            recent_ids = message_ids[-mail_count:]
            recent_ids.reverse()  # Plus recent en premier

            emails = []
            for msg_id in recent_ids:
                status, msg_data = mail.fetch(msg_id, "(RFC822.HEADER)")
                if status != "OK":
                    continue

                raw_email = msg_data[0][1]
                msg = email.message_from_bytes(raw_email)

                emails.append({
                    "subject": _decode_header(msg.get("Subject")),
                    "from": _decode_header(msg.get("From")),
                    "date": msg.get("Date", ""),
                    "message_id": msg.get("Message-ID", ""),
                })

            print(f"{len(emails)} emails recuperes depuis {config['host']}")
            return emails

        finally:
            try:
                mail.logout()
            except Exception:
                pass

    @task()
    def save_emails(emails: list[dict]) -> str:
        """Sauvegarde la liste des emails en JSON."""
        output_path = Path(OUTPUT_DIR) / "emails"
        output_path.mkdir(parents=True, exist_ok=True)

        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        filename = f"emails_{timestamp}.json"

        result = {
            "fetched_at": datetime.now().isoformat(),
            "count": len(emails),
            "emails": emails,
        }

        filepath = output_path / filename
        filepath.write_text(
            json.dumps(result, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )

        print(f"Emails sauvegardes : {filepath}")
        print(f"Nombre : {len(emails)}")
        return str(filepath)

    # Pipeline TaskFlow
    emails_data = fetch_emails()
    save_emails(emails_data)
