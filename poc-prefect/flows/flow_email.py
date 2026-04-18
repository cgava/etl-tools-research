"""
Flow Prefect : Connexion IMAP, recupere les N derniers emails.

Variables d'environnement requises :
    IMAP_HOST  - Serveur IMAP (ex: imap.gmail.com)
    IMAP_USER  - Adresse email
    IMAP_PASS  - Mot de passe ou mot de passe d'application

Usage :
    export IMAP_HOST=imap.gmail.com
    export IMAP_USER=mon@email.com
    export IMAP_PASS=monmotdepasse
    python flows/flow_email.py
    python flows/flow_email.py --count 20 --folder INBOX

Le fichier de sortie est enregistre dans ./output/
"""

from __future__ import annotations

import argparse
import email
import email.header
import imaplib
import json
import os
from datetime import datetime
from pathlib import Path

from prefect import flow, task, get_run_logger


OUTPUT_DIR = Path(__file__).resolve().parent.parent / "output"


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _decode_header(raw: str | None) -> str:
    """Decode un header MIME potentiellement encode."""
    if not raw:
        return ""
    parts = email.header.decode_header(raw)
    decoded = []
    for data, charset in parts:
        if isinstance(data, bytes):
            decoded.append(data.decode(charset or "utf-8", errors="replace"))
        else:
            decoded.append(data)
    return " ".join(decoded)


def _parse_date(raw: str | None) -> str | None:
    """Parse une date d'email en ISO 8601."""
    if not raw:
        return None
    try:
        parsed = email.utils.parsedate_to_datetime(raw)
        return parsed.isoformat()
    except Exception:
        return raw


# ---------------------------------------------------------------------------
# Tasks
# ---------------------------------------------------------------------------

@task(retries=1, retry_delay_seconds=5, name="connect-imap")
def connect_imap(host: str, user: str, password: str) -> imaplib.IMAP4_SSL:
    """Ouvre une connexion IMAP SSL."""
    logger = get_run_logger()
    logger.info("Connecting to %s as %s", host, user)
    conn = imaplib.IMAP4_SSL(host)
    conn.login(user, password)
    logger.info("Connected successfully")
    return conn


@task(name="fetch-emails")
def fetch_emails(conn: imaplib.IMAP4_SSL, folder: str, count: int) -> list[dict]:
    """Recupere les N derniers emails du dossier specifie."""
    logger = get_run_logger()

    status, _ = conn.select(folder, readonly=True)
    if status != "OK":
        raise RuntimeError(f"Cannot select folder '{folder}'")

    # Recherche tous les messages
    status, data = conn.search(None, "ALL")
    if status != "OK":
        raise RuntimeError("IMAP search failed")

    msg_ids = data[0].split()
    logger.info("Found %d messages in %s", len(msg_ids), folder)

    # Prend les N derniers
    recent_ids = msg_ids[-count:] if len(msg_ids) > count else msg_ids
    recent_ids = list(reversed(recent_ids))  # Plus recent d'abord

    emails = []
    for msg_id in recent_ids:
        status, msg_data = conn.fetch(msg_id, "(RFC822.HEADER)")
        if status != "OK":
            continue

        raw_header = msg_data[0][1]
        msg = email.message_from_bytes(raw_header)

        emails.append({
            "message_id": msg.get("Message-ID", ""),
            "subject": _decode_header(msg.get("Subject")),
            "from": _decode_header(msg.get("From")),
            "to": _decode_header(msg.get("To")),
            "date": _parse_date(msg.get("Date")),
            "folder": folder,
        })

    logger.info("Fetched %d emails", len(emails))
    return emails


@task(name="close-imap")
def close_imap(conn: imaplib.IMAP4_SSL) -> None:
    """Ferme proprement la connexion IMAP."""
    try:
        conn.close()
    except Exception:
        pass
    conn.logout()


@task(name="save-emails-json")
def save_emails_json(emails: list[dict]) -> str:
    """Sauvegarde la liste des emails en JSON."""
    logger = get_run_logger()
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    filename = f"emails_{timestamp}.json"
    filepath = OUTPUT_DIR / filename

    result = {
        "fetched_at": datetime.now().isoformat(),
        "count": len(emails),
        "emails": emails,
    }

    filepath.write_text(
        json.dumps(result, indent=2, ensure_ascii=False, default=str),
        encoding="utf-8",
    )

    logger.info("Saved %d emails to %s", len(emails), filepath)
    return str(filepath)


# ---------------------------------------------------------------------------
# Flow
# ---------------------------------------------------------------------------

@flow(name="email-fetcher", log_prints=True)
def fetch_recent_emails(
    count: int = 10,
    folder: str = "INBOX",
) -> str:
    """Recupere les N derniers emails via IMAP et les sauvegarde en JSON."""

    # Lecture des credentials depuis les variables d'environnement
    host = os.environ.get("IMAP_HOST")
    user = os.environ.get("IMAP_USER")
    password = os.environ.get("IMAP_PASS")

    if not all([host, user, password]):
        missing = [
            v for v in ("IMAP_HOST", "IMAP_USER", "IMAP_PASS")
            if not os.environ.get(v)
        ]
        raise ValueError(
            f"Variables d'environnement manquantes : {', '.join(missing)}. "
            "Voir le README pour la configuration."
        )

    conn = connect_imap(host, user, password)
    try:
        emails = fetch_emails(conn, folder, count)
    finally:
        close_imap(conn)

    filepath = save_emails_json(emails)
    print(f"Emails sauvegardes : {filepath}")
    print(f"  Nombre : {len(emails)}")
    if emails:
        print(f"  Dernier : {emails[0]['subject']}")
    return filepath


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Fetch recent emails via IMAP")
    parser.add_argument("--count", type=int, default=10, help="Nombre d'emails a recuperer")
    parser.add_argument("--folder", default="INBOX", help="Dossier IMAP")
    args = parser.parse_args()
    fetch_recent_emails(count=args.count, folder=args.folder)
