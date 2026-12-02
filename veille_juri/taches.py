"""Fonctions appelées par les opérateurs du DAG (PythonOperator / BranchPythonOperator).

Elles font le lien entre le contexte Airflow (ds, run_id, XCom, try_number)
et le code métier de etl.py / rapport.py, testable sans Airflow.
"""
from pathlib import Path

from sqlalchemy import create_engine

from . import config, etl, rapport, runs
from .api import ApiIndisponible, JudilibreClient
from .logs import get_logger, masquer


def _contexte(context):
    ti, ds, run_id = context["ti"], context["ds"], context["run_id"]
    engine = create_engine(config.database_url())
    log = get_logger(run_id)
    runs.noter_tentative(engine, run_id, ti.task_id, ti.try_number)
    return ti, ds, run_id, engine, log


# --------------------------------------------------------------- Branching
def check_api(**context):
    """Branche ETL si l'API répond, sinon branche dégradée (cas « Météo capricieuse »).

    Tant qu'il reste des tentatives, on lève une exception : Airflow réessaie
    avec un délai croissant (retry_exponential_backoff) et les retries sont
    visibles dans l'UI. À la dernière tentative, on bascule en mode dégradé au
    lieu d'échouer : « le pipeline fonctionne quand même ».
    """
    ti, ds, run_id, engine, log = _contexte(context)
    client = JudilibreClient.depuis_config(log)
    runs.demarrer(engine, run_id, ds, client.mode)

    if client.healthcheck():
        log.info("CHECK_API | API Judilibre disponible (mode %s) -> lancement de l'ETL", client.mode)
        return "extract"

    max_tries = getattr(ti, "max_tries", 0) or 0
    if ti.try_number <= max_tries:
        log.warning("CHECK_API | API indisponible (tentative %s/%s) : nouvel essai par Airflow",
                    ti.try_number, max_tries + 1)
        raise ApiIndisponible(f"Healthcheck KO, tentative {ti.try_number}/{max_tries + 1}")
    log.error("CHECK_API | API toujours indisponible après %s tentative(s) -> mode dégradé",
              ti.try_number)
    return "alerte_api_down"


# --------------------------------------------------------------------- ETL
def extract(**context):
    ti, ds, run_id, engine, log = _contexte(context)
    client = JudilibreClient.depuis_config(log)
    dag_run = context.get("dag_run")
    conf = (getattr(dag_run, "conf", None) or {}) if dag_run else {}
    rejouer = config.get_bool("REJOUER_STAGING") or bool(conf.get("rejouer_staging"))
    stats = etl.extract(client, ds, log, rejouer=rejouer)
    runs.enregistrer(engine, run_id, total_api=stats["total_api"], extraites=stats["extraites"])
    return stats


def transform(**context):
    ti, ds, run_id, engine, log = _contexte(context)
    ext = ti.xcom_pull(task_ids="extract")
    df, stats = etl.transform(ext["staging"], ds, run_id, log)
    stats["propre"] = etl.sauver_propre(df, Path(ext["staging"]), ds)
    runs.enregistrer(engine, run_id, quarantaine=stats["quarantaine"],
                     doublons_lot=stats["doublons_lot"])
    return stats


def load(**context):
    ti, ds, run_id, engine, log = _contexte(context)
    ext, tra = ti.xcom_pull(task_ids="extract"), ti.xcom_pull(task_ids="transform")
    df = etl.lire_propre(tra["propre"])
    stats = etl.load(df, engine, run_id, log, extraites=ext["extraites"])
    etl.controle_rapprochement(ext, tra, stats, log)
    runs.enregistrer(engine, run_id, inserees=stats["inserees"],
                     doublons_evites=stats["doublons_evites"])
    return stats


def build_excel(**context):
    ti, ds, run_id, engine, log = _contexte(context)
    ext, tra, loa = (ti.xcom_pull(task_ids=t) for t in ("extract", "transform", "load"))
    completude, _ = rapport.indicateurs_run({}, ext, tra, loa)
    run = runs.cloturer(engine, run_id, "OK", completude=completude, message="Run complet")
    infos = rapport.construire_excel(engine, ds, run, ext, tra, loa)
    runs.enregistrer(engine, run_id, fichier_excel=infos["excel"], sha256_excel=infos["sha256_excel"])
    log.info("BUILD_EXCEL | %s | sha256=%s", Path(infos["excel"]).name, infos["sha256_excel"])
    sujet, corps = rapport.mail_normal(ds, infos)
    return {**infos, "sujet": sujet, "html": corps}


# ------------------------------------------------------------ Mode dégradé
def alerte_api_down(**context):
    ti, ds, run_id, engine, log = _contexte(context)
    log.error("ALERTE | API Judilibre indisponible pour le %s : envoi du dernier Excel valide", ds)
    run = runs.cloturer(engine, run_id, "DEGRADE",
                        message="API indisponible : dernier Excel valide renvoyé")
    infos = rapport.construire_excel_degrade(engine, ds, run)
    runs.enregistrer(engine, run_id, fichier_excel=infos["excel"], sha256_excel=infos["sha256_excel"])
    log.warning("MODE DÉGRADÉ | fichier=%s | données du %s | sha256=%s",
                Path(infos["excel"]).name, infos["source"], infos["sha256_excel"])
    sujet, corps = rapport.mail_degrade(ds, infos)
    return {**infos, "sujet": sujet, "html": corps}


# ------------------------------------------------------------------ Mails
def simuler_mail(sujet, html, fichiers, **context):
    """Remplace l'EmailOperator quand ENVOI_MAIL=false : le mail est écrit dans output/mails/."""
    ds, run_id = context["ds"], context["run_id"]
    log = get_logger(run_id)
    dossier = config.OUTPUT_DIR / "mails"
    dossier.mkdir(parents=True, exist_ok=True)
    chemin = dossier / f"{ds}_{context['ti'].task_id}.html"
    pieces = "".join(f"<li>{f}</li>" for f in (fichiers or []))
    chemin.write_text(
        f"<p><b>Objet :</b> {sujet}</p><p><b>Pièces jointes :</b></p><ul>{pieces}</ul><hr>{html}",
        encoding="utf-8")
    log.info("MAIL | ENVOI_MAIL=false : mail non envoyé, copie écrite dans %s", chemin)
    return str(chemin)


# ------------------------------------------------------- Callback d'échec
def echec(context):
    """on_failure_callback : trace le statut KO dans pipeline_runs (KPI « Statut du run »)."""
    try:
        ti, run_id = context["ti"], context["run_id"]
        exc = context.get("exception")
        message = masquer(f"Échec de {ti.task_id} : {type(exc).__name__}: {exc}")[:500]
        engine = create_engine(config.database_url())
        runs.noter_tentative(engine, run_id, ti.task_id, ti.try_number)
        runs.cloturer(engine, run_id, "KO", message=message)
        get_logger(run_id).error("RUN KO | %s", message)
    except Exception:  # un callback ne doit jamais masquer l'erreur d'origine
        pass
