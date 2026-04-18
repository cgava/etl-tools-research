"""
Exemples de configuration du scheduling dans Airflow 2.x.

Montre les differentes facons de planifier l'execution des DAGs :
- Expressions cron
- Presets Airflow
- Timetables personnalises (Airflow 2.2+)
- DatasetTriggeredTimetable (Airflow 2.4+)
"""

from datetime import datetime, timedelta

# ============================================================
# 1. Presets Airflow (schedule_interval ou schedule)
# ============================================================
# Les presets sont des raccourcis pour les expressions cron courantes.

SCHEDULE_PRESETS = {
    "@once": "Execution unique",
    "@hourly": "Toutes les heures (0 * * * *)",
    "@daily": "Tous les jours a minuit (0 0 * * *)",
    "@weekly": "Toutes les semaines le dimanche (0 0 * * 0)",
    "@monthly": "Tous les mois le 1er (0 0 1 * *)",
    "@yearly": "Tous les ans le 1er janvier (0 0 1 1 *)",
    None: "Pas de scheduling automatique (trigger manuel uniquement)",
}

# ============================================================
# 2. Expressions cron
# ============================================================
# Format : minute heure jour_du_mois mois jour_de_la_semaine

CRON_EXAMPLES = {
    "0 6 * * *": "Tous les jours a 6h du matin",
    "0 */4 * * *": "Toutes les 4 heures",
    "30 8 * * 1-5": "Lundi a vendredi a 8h30",
    "0 9 1,15 * *": "Le 1er et le 15 de chaque mois a 9h",
    "0 0 * * 0": "Tous les dimanches a minuit",
    "*/15 * * * *": "Toutes les 15 minutes",
}

# ============================================================
# 3. timedelta (intervalle fixe)
# ============================================================
# Utile pour des intervalles qui ne correspondent pas a un cron.

# with DAG(
#     dag_id="every_90_minutes",
#     schedule=timedelta(minutes=90),
#     ...
# ) as dag:
#     ...

# ============================================================
# 4. Timetable personnalise (Airflow 2.2+)
# ============================================================
# Pour des cas complexes (jours feries, horaires de marche, etc.)

from airflow.timetables.base import DagRunInfo, DataInterval, TimeRestriction, Timetable


class WeekdayOnlyTimetable(Timetable):
    """Execute le DAG uniquement les jours ouvrables (lundi-vendredi).

    Exemple de timetable personnalise. A enregistrer comme plugin Airflow
    pour l'utiliser dans un DAG.
    """

    description = "Execution les jours ouvrables uniquement"

    def infer_manual_data_interval(self, *, run_after: datetime) -> DataInterval:
        # Pour les triggers manuels
        start = run_after.replace(hour=0, minute=0, second=0, microsecond=0)
        return DataInterval(start=start, end=start + timedelta(days=1))

    def next_dagrun_info(
        self,
        *,
        last_automated_data_interval: DataInterval | None,
        restriction: TimeRestriction,
    ) -> DagRunInfo | None:
        if last_automated_data_interval is None:
            # Premier run
            next_start = restriction.earliest
            if next_start is None:
                return None
        else:
            next_start = last_automated_data_interval.end

        if next_start is None:
            return None

        # Avancer jusqu'au prochain jour ouvrable
        while next_start.weekday() >= 5:  # 5=samedi, 6=dimanche
            next_start += timedelta(days=1)

        # Verifier la restriction de fin
        if restriction.latest is not None and next_start > restriction.latest:
            return None

        next_end = next_start + timedelta(days=1)
        return DagRunInfo.interval(start=next_start, end=next_end)


# Utilisation :
# with DAG(
#     dag_id="weekday_dag",
#     timetable=WeekdayOnlyTimetable(),
#     ...
# ) as dag:
#     ...


# ============================================================
# 5. Dataset-triggered scheduling (Airflow 2.4+)
# ============================================================
# Un DAG peut etre declenche par la mise a jour d'un dataset
# produit par un autre DAG.

# from airflow.datasets import Dataset
#
# # DAG producteur
# my_dataset = Dataset("s3://bucket/path/to/data.csv")
#
# with DAG(dag_id="producer", ...) as producer_dag:
#     @task(outlets=[my_dataset])
#     def produce_data():
#         # ... produit les donnees ...
#         pass
#
# # DAG consommateur - declenche quand le dataset est mis a jour
# with DAG(
#     dag_id="consumer",
#     schedule=[my_dataset],
#     ...
# ) as consumer_dag:
#     @task()
#     def consume_data():
#         # ... consomme les donnees ...
#         pass


# ============================================================
# 6. Recapitulatif pour le POC ETL personnel
# ============================================================
POC_SCHEDULING_RECOMMENDATIONS = {
    "web_article_scraper": {
        "schedule": "@daily",
        "raison": "Un scrape par jour suffit pour les articles",
    },
    "youtube_metadata": {
        "schedule": "@weekly",
        "raison": "Les metadonnees YouTube changent peu souvent",
    },
    "email_imap_reader": {
        "schedule": "0 */6 * * *",
        "raison": "Toutes les 6h pour ne pas surcharger le serveur IMAP",
    },
}
