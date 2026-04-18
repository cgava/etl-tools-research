"""Asset Dagster : connexion IMAP pour recuperer les derniers emails."""

import email
import email.header
import imaplib
import json
import os
import datetime

from dagster import asset, AssetExecutionContext, Config, EnvVar


class EmailFetchConfig(Config):
    """Configuration pour la recuperation d'emails via IMAP."""

    max_emails: int = 10
    output_dir: str = "output/emails"
    mailbox: str = "INBOX"


@asset(
    group_name="ingestion",
    description=(
        "Connexion IMAP a une boite mail, recupere les N derniers emails "
        "(sujet, expediteur, date) et sauvegarde en JSON."
    ),
    metadata={"category": "email", "format": "json"},
)
def email_fetch_asset(context: AssetExecutionContext, config: EmailFetchConfig) -> dict:
    """Recupere les derniers emails via IMAP.

    Variables d'environnement requises :
      - IMAP_HOST : serveur IMAP (ex: imap.gmail.com)
      - IMAP_USER : adresse email
      - IMAP_PASS : mot de passe ou mot de passe d'application
    """

    # Lire les credentials depuis les variables d'environnement
    imap_host = os.environ.get("IMAP_HOST")
    imap_user = os.environ.get("IMAP_USER")
    imap_pass = os.environ.get("IMAP_PASS")

    if not all([imap_host, imap_user, imap_pass]):
        raise ValueError(
            "Variables d'environnement manquantes. "
            "Definissez IMAP_HOST, IMAP_USER et IMAP_PASS."
        )

    max_emails = config.max_emails
    output_dir = config.output_dir
    mailbox = config.mailbox

    context.log.info(f"Connexion IMAP a {imap_host} en tant que {imap_user}")

    # Connexion IMAP SSL
    mail = imaplib.IMAP4_SSL(imap_host)
    try:
        mail.login(imap_user, imap_pass)
        context.log.info("Connexion IMAP reussie")

        mail.select(mailbox, readonly=True)

        # Rechercher tous les messages
        status, messages = mail.search(None, "ALL")
        if status != "OK":
            raise RuntimeError(f"Erreur lors de la recherche : {status}")

        message_ids = messages[0].split()
        total_messages = len(message_ids)
        context.log.info(f"Total messages dans {mailbox} : {total_messages}")

        # Prendre les N derniers
        ids_to_fetch = message_ids[-max_emails:] if total_messages > max_emails else message_ids

        emails_data = []
        for msg_id in reversed(ids_to_fetch):
            status, msg_data = mail.fetch(msg_id, "(RFC822.HEADER)")
            if status != "OK":
                context.log.warning(f"Impossible de recuperer le message {msg_id}")
                continue

            raw_header = msg_data[0][1]
            msg = email.message_from_bytes(raw_header)

            # Decoder le sujet
            subject_parts = email.header.decode_header(msg.get("Subject", ""))
            subject = ""
            for part, charset in subject_parts:
                if isinstance(part, bytes):
                    subject += part.decode(charset or "utf-8", errors="replace")
                else:
                    subject += part

            # Decoder l'expediteur
            from_parts = email.header.decode_header(msg.get("From", ""))
            from_addr = ""
            for part, charset in from_parts:
                if isinstance(part, bytes):
                    from_addr += part.decode(charset or "utf-8", errors="replace")
                else:
                    from_addr += part

            date_str = msg.get("Date", "")

            emails_data.append(
                {
                    "subject": subject.strip(),
                    "from": from_addr.strip(),
                    "date": date_str.strip(),
                    "message_id": msg.get("Message-ID", "").strip(),
                }
            )

        context.log.info(f"Recupere {len(emails_data)} emails")

    finally:
        try:
            mail.logout()
        except Exception:
            pass

    # Sauvegarder en JSON
    os.makedirs(output_dir, exist_ok=True)
    timestamp = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
    filename = f"{timestamp}_emails.json"
    filepath = os.path.join(output_dir, filename)

    result = {
        "host": imap_host,
        "user": imap_user,
        "mailbox": mailbox,
        "total_in_mailbox": total_messages,
        "fetched_count": len(emails_data),
        "fetched_at": datetime.datetime.now().isoformat(),
        "emails": emails_data,
    }

    with open(filepath, "w", encoding="utf-8") as f:
        json.dump(result, f, indent=2, ensure_ascii=False)

    context.log.info(f"Emails sauvegardes : {filepath}")

    return result
