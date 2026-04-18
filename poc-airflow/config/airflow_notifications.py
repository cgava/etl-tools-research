"""
Exemples de configuration des notifications Airflow.

Ce fichier montre comment configurer les notifications email en cas d'echec,
ainsi que les callbacks personnalises.
"""

from datetime import timedelta

from airflow.utils.email import send_email


# ============================================================
# 1. Notification email via default_args
# ============================================================
# Configurer dans airflow.cfg ou via env vars :
#   AIRFLOW__SMTP__SMTP_HOST=smtp.gmail.com
#   AIRFLOW__SMTP__SMTP_PORT=587
#   AIRFLOW__SMTP__SMTP_STARTTLS=True
#   AIRFLOW__SMTP__SMTP_SSL=False
#   AIRFLOW__SMTP__SMTP_USER=votre.email@gmail.com
#   AIRFLOW__SMTP__SMTP_PASSWORD=mot_de_passe_app
#   AIRFLOW__SMTP__SMTP_MAIL_FROM=votre.email@gmail.com

default_args_with_email = {
    "owner": "etl-poc",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    # Notifications email natives
    "email": ["admin@example.com"],
    "email_on_failure": True,
    "email_on_retry": False,
    "email_on_success": False,  # Disponible via callback (voir ci-dessous)
}


# ============================================================
# 2. Callbacks personnalises
# ============================================================
def on_failure_callback(context):
    """Callback appele quand un task echoue.

    Le `context` contient toutes les infos sur le task, le DAG run, etc.
    Peut etre utilise pour envoyer des notifications Slack, Discord, etc.
    """
    task_instance = context["task_instance"]
    dag_id = context["dag"].dag_id
    task_id = task_instance.task_id
    execution_date = context["execution_date"]
    exception = context.get("exception", "Inconnue")

    subject = f"[Airflow] ECHEC - {dag_id}.{task_id}"
    body = f"""
    <h2>Task en echec</h2>
    <p><b>DAG :</b> {dag_id}</p>
    <p><b>Task :</b> {task_id}</p>
    <p><b>Date d'execution :</b> {execution_date}</p>
    <p><b>Erreur :</b> {exception}</p>
    <p><b>Log :</b> <a href="{task_instance.log_url}">Voir les logs</a></p>
    """

    # Envoi email via Airflow
    send_email(
        to=["admin@example.com"],
        subject=subject,
        html_content=body,
    )

    # Exemple : notification webhook (Slack, Discord, Mattermost...)
    # import requests
    # requests.post("https://hooks.slack.com/services/...", json={
    #     "text": f":x: Task {dag_id}.{task_id} a echoue : {exception}"
    # })

    print(f"Notification envoyee pour echec : {dag_id}.{task_id}")


def on_success_callback(context):
    """Callback appele quand un task reussit."""
    task_instance = context["task_instance"]
    dag_id = context["dag"].dag_id
    print(f"Succes : {dag_id}.{task_instance.task_id}")


def on_sla_miss_callback(dag, task_list, blocking_task_list, slas, blocking_tis):
    """Callback appele quand un SLA est depasse."""
    dag_id = dag.dag_id
    task_ids = [t.task_id for t in task_list]
    print(f"SLA depasse pour {dag_id} : tasks {task_ids}")


# ============================================================
# 3. Exemple d'utilisation dans un DAG
# ============================================================
# from airflow import DAG
# from config.airflow_notifications import (
#     default_args_with_email,
#     on_failure_callback,
#     on_success_callback,
# )
#
# with DAG(
#     dag_id="mon_dag",
#     default_args=default_args_with_email,
#     on_failure_callback=on_failure_callback,  # Au niveau DAG
#     on_success_callback=on_success_callback,
#     ...
# ) as dag:
#     ...
