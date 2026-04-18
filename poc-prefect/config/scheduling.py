"""
Exemple de configuration de scheduling Prefect.

Ce script montre comment deployer des flows avec des schedules cron.

Usage :
    # Creer les deployments (necessite un serveur Prefect en cours d'execution)
    python config/scheduling.py

    # Ou via la CLI Prefect :
    prefect deployment run "web-article-scraper/web-article-daily"
"""

from __future__ import annotations

from prefect.client.schemas.schedules import CronSchedule

# Import des flows
import sys
from pathlib import Path

# Ajouter le repertoire parent au path pour les imports
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from flows.flow_web_article import scrape_web_article
from flows.flow_youtube import extract_youtube_video
from flows.flow_email import fetch_recent_emails


def create_deployments():
    """
    Cree les deployments Prefect avec schedules cron.

    Prefect 3.x utilise .serve() pour deployer directement depuis le code.
    """

    # -----------------------------------------------------------------------
    # Deployment 1 : Scrape d'article web - tous les jours a 8h
    # -----------------------------------------------------------------------
    web_deployment = scrape_web_article.to_deployment(
        name="web-article-daily",
        cron="0 8 * * *",  # Tous les jours a 8h00
        parameters={
            "url": "https://en.wikipedia.org/wiki/Extract,_transform,_load",
        },
        tags=["web", "scraping", "daily"],
        description="Scrape quotidien d'un article web vers Markdown",
    )

    # -----------------------------------------------------------------------
    # Deployment 2 : Fetch emails - toutes les heures
    # -----------------------------------------------------------------------
    email_deployment = fetch_recent_emails.to_deployment(
        name="email-check-hourly",
        cron="0 * * * *",  # Toutes les heures
        parameters={
            "count": 5,
            "folder": "INBOX",
        },
        tags=["email", "imap", "hourly"],
        description="Verification horaire des nouveaux emails",
    )

    # -----------------------------------------------------------------------
    # Deployment 3 : YouTube metadata - tous les lundis a 9h
    # -----------------------------------------------------------------------
    youtube_deployment = extract_youtube_video.to_deployment(
        name="youtube-weekly",
        cron="0 9 * * 1",  # Tous les lundis a 9h00
        parameters={
            "url": "https://www.youtube.com/watch?v=dQw4w9WgXcQ",
        },
        tags=["youtube", "metadata", "weekly"],
        description="Extraction hebdomadaire de metadonnees YouTube",
    )

    # -----------------------------------------------------------------------
    # Servir tous les deployments
    # -----------------------------------------------------------------------
    print("Demarrage du worker avec les deployments suivants :")
    print("  - web-article-daily    : tous les jours a 8h00")
    print("  - email-check-hourly   : toutes les heures")
    print("  - youtube-weekly       : tous les lundis a 9h00")
    print()
    print("Ctrl+C pour arreter.")
    print()

    # serve() bloque et attend les runs schedules
    from prefect import serve as prefect_serve

    prefect_serve(
        web_deployment,
        email_deployment,
        youtube_deployment,
    )


# ---------------------------------------------------------------------------
# Reference rapide des expressions cron
# ---------------------------------------------------------------------------
CRON_EXAMPLES = """
# Expressions cron courantes pour reference :
#
# "*/5 * * * *"    -> Toutes les 5 minutes
# "0 * * * *"      -> Toutes les heures
# "0 8 * * *"      -> Tous les jours a 8h
# "0 8 * * 1-5"    -> Du lundi au vendredi a 8h
# "0 9 * * 1"      -> Tous les lundis a 9h
# "0 0 1 * *"      -> Le premier de chaque mois a minuit
# "0 8,20 * * *"   -> Deux fois par jour (8h et 20h)
"""


if __name__ == "__main__":
    create_deployments()
