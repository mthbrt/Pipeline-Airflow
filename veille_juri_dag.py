"""DAG « veille_juri » : veille jurisprudentielle quotidienne.

                ┌─► extract ─► transform ─► load ─► build_excel ─► send_mail
    check_api ──┤
    (branche)   └─► alerte_api_down ─► send_mail_degrade

Chaque matin à 7 h, le DAG traite les décisions de la veille ({{ ds }}) des 1re et
2e chambres civiles de la Cour de cassation et envoie un Excel aux juristes.
Le code de chaque tâche est dans le dossier utils/ (un fichier par étape).
"""
import os
from datetime import datetime, timedelta

# Opérateurs Airflow 3
from airflow.providers.smtp.operators.smtp import EmailOperator
from airflow.providers.standard.operators.python import BranchPythonOperator, PythonOperator
from airflow.sdk import DAG
from airflow.timetables.interval import CronDataIntervalTimetable

# Une tâche = une fonction, rangée dans le fichier de son étape (dossier utils/)
from utils import alertes, api, chargement, extraction, rapport_excel, transformation
from utils.config import DERNIER_EXCEL

DESTINATAIRES = os.environ.get("MAIL_DESTINATAIRES", "")
ENVOI_MAIL = os.environ.get("ENVOI_MAIL") == "1"

default_args = {
    "owner": "maxime.barreau",
    "email": DESTINATAIRES,
    "email_on_failure": ENVOI_MAIL,           # mail automatique en cas d'échec
    "retries": 2,                             # relance d'une tâche qui plante
    "retry_delay": timedelta(seconds=10),
    "on_failure_callback": alertes.echec,     # statut KO dans la table runs
}


def mail(task_id, sujet, message):
    """EmailOperator avec le dernier Excel en pièce jointe.
    Sans compte SEL configuré (ENVOI_MAIL=0), le mail est seulement écrit dans les logs."""
    if ENVOI_MAIL:
        return EmailOperator(task_id=task_id, to=DESTINATAIRES, subject=sujet,
                             html_content=message, files=[DERNIER_EXCEL])
    return PythonOperator(task_id=task_id, python_callable=alertes.simuler_mail, op_kwargs={"sujet": sujet})


with DAG(
    "veille_juri",
    default_args=default_args,
    # Tous les jours à 7 h ; avec cet intervalle, {{ ds }} est la date de la veille.
    schedule=CronDataIntervalTimetable("0 7 * * *", timezone="Europe/Paris"),
    start_date=datetime(2026, 12, 1),
    catchup=False,
) as dag:
    check_api = BranchPythonOperator(task_id="check_api", python_callable=api.check_api)
    extract = PythonOperator(task_id="extract", python_callable=extraction.extract)
    transform = PythonOperator(task_id="transform", python_callable=transformation.tache_transform)
    load = PythonOperator(task_id="load", python_callable=chargement.tache_load)
    build_excel = PythonOperator(task_id="build_excel", python_callable=rapport_excel.build_excel)
    send_mail = mail("send_mail", "Veille jurisprudentielle du {{ ds }}",
                     "Bonjour, vous trouverez la veille du {{ ds }} en pièce jointe.")

    alerte_api_down = PythonOperator(task_id="alerte_api_down", python_callable=alertes.alerte_api_down)
    send_mail_degrade = mail("send_mail_degrade", "DONNÉES NON À JOUR - veille du {{ ds }}",
                             "L'API Judilibre ne répond pas. Ci-joint la dernière veille valide.")

    check_api >> [extract, alerte_api_down]
    extract >> transform >> load >> build_excel >> send_mail
    alerte_api_down >> send_mail_degrade
