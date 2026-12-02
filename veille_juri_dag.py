"""DAG « veille_juri » : veille jurisprudentielle quotidienne (TD3).

                ┌─► extract ─► transform ─► load ─► build_excel ─► send_mail
    check_api ──┤
    (branche)   └─► alerte_api_down ─► send_mail_degrade

Chaque matin à 7 h, le DAG traite les décisions de la veille ({{ ds }}) des 1re et
2e chambres civiles de la Cour de cassation et envoie un Excel aux juristes.
"""
import os
from datetime import datetime, timedelta

# Airflow 3 : mêmes classes qu'au TD3, rangées dans de nouveaux modules.
from airflow.providers.smtp.operators.smtp import EmailOperator
from airflow.providers.standard.operators.python import BranchPythonOperator, PythonOperator
from airflow.sdk import DAG
from airflow.timetables.interval import CronDataIntervalTimetable

from utils import veille_etl as etl

DESTINATAIRES = os.environ.get("MAIL_DESTINATAIRES", "")
ENVOI_MAIL = os.environ.get("ENVOI_MAIL") == "1"

default_args = {
    "owner": "maxime.barreau",
    "email": DESTINATAIRES,
    "email_on_failure": ENVOI_MAIL,           # mail automatique en cas d'échec (TD3 3.5.2)
    "retries": 3,                             # relances en cas de plantage (TD3 3.3.1)
    "retry_delay": timedelta(seconds=10),
    "retry_exponential_backoff": 2.0,         # délai doublé à chaque essai : 10 s, 20 s, 40 s minimum (slide 43)
    "on_failure_callback": etl.echec,         # statut KO dans la table runs
}


def mail(task_id, sujet, message):
    """EmailOperator (TD3 3.4.3) avec le dernier Excel en pièce jointe."""
    if ENVOI_MAIL:
        return EmailOperator(task_id=task_id, to=DESTINATAIRES, subject=sujet,
                             html_content=message, files=[etl.DERNIER_EXCEL])
    return PythonOperator(task_id=task_id, python_callable=etl.simuler_mail, op_kwargs={"sujet": sujet})


with DAG(
    "veille_juri",
    default_args=default_args,
    # Tous les jours à 7 h ; l'intervalle fait que {{ ds }} est la veille.
    schedule=CronDataIntervalTimetable("0 7 * * *", timezone="Europe/Paris"),
    start_date=datetime(2026, 12, 1),
    catchup=False,
) as dag:
    check_api = BranchPythonOperator(task_id="check_api", python_callable=etl.check_api)
    extract = PythonOperator(task_id="extract", python_callable=etl.extract)
    transform = PythonOperator(task_id="transform", python_callable=etl.tache_transform)
    load = PythonOperator(task_id="load", python_callable=etl.tache_load)
    build_excel = PythonOperator(task_id="build_excel", python_callable=etl.build_excel)
    send_mail = mail("send_mail", "Veille jurisprudentielle du {{ ds }}",
                     "Bonjour, vous trouverez la veille du {{ ds }} en pièce jointe.")

    alerte_api_down = PythonOperator(task_id="alerte_api_down", python_callable=etl.alerte_api_down)
    send_mail_degrade = mail("send_mail_degrade", "DONNÉES NON À JOUR - veille du {{ ds }}",
                             "L'API Judilibre ne répond pas. Ci-joint la dernière veille valide.")

    check_api >> [extract, alerte_api_down]
    extract >> transform >> load >> build_excel >> send_mail
    alerte_api_down >> send_mail_degrade
