"""Point d'entree Dagster : enregistre tous les assets, schedules, et sensors."""

from dagster import (
    Definitions,
    ScheduleDefinition,
    define_asset_job,
)

from assets import web_article_asset, youtube_metadata_asset, email_fetch_asset
from config.notifications import on_failure_sensor

# --- Jobs ---

# Job qui materialise tous les assets d'ingestion
ingestion_job = define_asset_job(
    name="ingestion_job",
    selection="*",  # tous les assets
    description="Materialise tous les assets d'ingestion (web, youtube, email).",
)

# Jobs individuels pour chaque asset
web_article_job = define_asset_job(
    name="web_article_job",
    selection=[web_article_asset],
    description="Scrape un article web uniquement.",
)

youtube_job = define_asset_job(
    name="youtube_job",
    selection=[youtube_metadata_asset],
    description="Recupere les metadonnees YouTube uniquement.",
)

email_job = define_asset_job(
    name="email_job",
    selection=[email_fetch_asset],
    description="Recupere les emails IMAP uniquement.",
)

# --- Schedules ---

# Ingestion complete quotidienne a 6h du matin
daily_ingestion_schedule = ScheduleDefinition(
    job=ingestion_job,
    cron_schedule="0 6 * * *",  # tous les jours a 06:00
    name="daily_ingestion_schedule",
    description="Lance l'ingestion complete chaque jour a 6h.",
)

# Scraping web toutes les 4 heures
web_article_schedule = ScheduleDefinition(
    job=web_article_job,
    cron_schedule="0 */4 * * *",  # toutes les 4 heures
    name="web_article_schedule",
    description="Scrape des articles web toutes les 4 heures.",
)

# Emails toutes les heures
email_schedule = ScheduleDefinition(
    job=email_job,
    cron_schedule="0 * * * *",  # toutes les heures
    name="email_schedule",
    description="Recupere les derniers emails toutes les heures.",
)

# --- Definitions ---

defs = Definitions(
    assets=[web_article_asset, youtube_metadata_asset, email_fetch_asset],
    jobs=[ingestion_job, web_article_job, youtube_job, email_job],
    schedules=[daily_ingestion_schedule, web_article_schedule, email_schedule],
    sensors=[on_failure_sensor],
)
