"""Exemples de configurations de scheduling Dagster.

Ce fichier illustre differentes strategies de scheduling possibles.
Les schedules actifs sont definis dans definitions.py.
"""

from dagster import ScheduleDefinition, define_asset_job

# --- Exemples de cron schedules ---

# Toutes les 15 minutes
# cron_schedule="*/15 * * * *"

# Toutes les heures a la minute 30
# cron_schedule="30 * * * *"

# Tous les jours a minuit
# cron_schedule="0 0 * * *"

# Tous les lundis a 9h
# cron_schedule="0 9 * * 1"

# Le premier de chaque mois a 6h
# cron_schedule="0 6 1 * *"

# --- Exemple avec run_config pour passer des parametres ---

# from dagster import RunConfig
# from assets.web_article import WebArticleConfig
#
# custom_web_schedule = ScheduleDefinition(
#     job=web_article_job,
#     cron_schedule="0 8 * * *",
#     name="custom_web_schedule",
#     run_config=RunConfig(
#         ops={
#             "web_article_asset": WebArticleConfig(
#                 url="https://news.ycombinator.com",
#                 output_dir="output/hackernews",
#             )
#         }
#     ),
# )

# --- Exemple avec timezone ---

# schedule_with_tz = ScheduleDefinition(
#     job=ingestion_job,
#     cron_schedule="0 6 * * *",
#     execution_timezone="Europe/Paris",
#     name="paris_morning_schedule",
# )
