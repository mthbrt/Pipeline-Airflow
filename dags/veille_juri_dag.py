"""DAG « veille_juri » : veille jurisprudentielle quotidienne (TD3).

                 ┌─► extract ─► transform ─► load ─► build_excel ─► send_mail
    check_api ───┤
    (Branch)     └─► alerte_api_down ─► send_mail_degrade

Tous les matins à 7 h (Europe/Paris), le run traite les décisions de la veille :
la timetable à intervalle fait que {{ ds }} = début de l'intervalle = la veille.
"""
import sys
from datetime import timedelta
from pathlib import Path

import pendulum

# Le package veille_juri est à la racine du projet, un niveau au-dessus de dags/.
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

try:  # Airflow 3
    from airflow.providers.standard.operators.python import BranchPythonOperator, PythonOperator
    from airflow.sdk import DAG
except ImportError:  # Airflow 2
    from airflow import DAG
    from airflow.operators.python import BranchPythonOperator, PythonOperator
from airflow.timetables.interval import CronDataIntervalTimetable

from veille_juri import config, taches

MAIL_ACTIF = config.mail_actif()

default_args = {
    "owner": "veille_juri",
    # Retries espacés avec délai croissant (slide 43 « Retry espacés »).
    "retries": int(config.env("RETRIES", 3)),
    "retry_delay": timedelta(seconds=int(config.env("RETRY_DELAY_SECONDS", 30))),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=10),
    "execution_timeout": timedelta(minutes=15),
    # Alerting en cas d'échec (TD3 3.5.2 et slide 43).
    "email": config.destinataires(),
    "email_on_failure": MAIL_ACTIF,
    "email_on_retry": False,
    "on_failure_callback": taches.echec,
}


def tache_mail(task_id, source):
    """EmailOperator si ENVOI_MAIL=true, sinon simulation (mail écrit dans output/mails/)."""
    sujet = f"{{{{ ti.xcom_pull(task_ids='{source}')['sujet'] }}}}"
    corps = f"{{{{ ti.xcom_pull(task_ids='{source}')['html'] }}}}"
    fichiers = [f"{{{{ ti.xcom_pull(task_ids='{source}')['excel'] }}}}"]
    if MAIL_ACTIF:
        try:
            from airflow.providers.smtp.operators.smtp import EmailOperator
        except ImportError:
            from airflow.operators.email import EmailOperator
        return EmailOperator(
            task_id=task_id,
            to=config.destinataires(),
            from_email=config.env("SMTP_MAIL_FROM"),
            subject=sujet,
            html_content=corps,
            files=fichiers,
        )
    return PythonOperator(
        task_id=task_id,
        python_callable=taches.simuler_mail,
        op_kwargs={"sujet": sujet, "html": corps, "fichiers": fichiers},
    )


with DAG(
    dag_id="veille_juri",
    description="Veille jurisprudentielle Cour de cassation (civ1, civ2) pour la direction juridique",
    default_args=default_args,
    schedule=CronDataIntervalTimetable("0 7 * * *", timezone="Europe/Paris"),
    start_date=pendulum.datetime(2026, 12, 1, tz="Europe/Paris"),
    catchup=False,
    max_active_runs=1,
    params={"rejouer_staging": False},
    tags=["UE12", "qualite", "judilibre"],
) as dag:

    check_api = BranchPythonOperator(
        task_id="check_api",
        python_callable=taches.check_api,
        retry_delay=timedelta(seconds=int(config.env("RETRY_DELAY_CHECK_SECONDS", 10))),
    )
    extract = PythonOperator(task_id="extract", python_callable=taches.extract)
    transform = PythonOperator(task_id="transform", python_callable=taches.transform, retries=0)
    load = PythonOperator(task_id="load", python_callable=taches.load, retries=1)
    build_excel = PythonOperator(task_id="build_excel", python_callable=taches.build_excel, retries=1)
    send_mail = tache_mail("send_mail", "build_excel")

    alerte_api_down = PythonOperator(task_id="alerte_api_down", python_callable=taches.alerte_api_down)
    send_mail_degrade = tache_mail("send_mail_degrade", "alerte_api_down")

    check_api >> [extract, alerte_api_down]
    extract >> transform >> load >> build_excel >> send_mail
    alerte_api_down >> send_mail_degrade
