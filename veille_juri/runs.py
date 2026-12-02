"""Journal des exécutions dans la base (slide 43 : « Journaliser les traitements »).

Permet d'identifier a posteriori les jours où le traitement n'est pas passé,
et alimente le KPI « Statut du run » (OK / DÉGRADÉ / KO, durée, retries).
"""
from datetime import datetime, timezone

from sqlalchemy import text

DDL_RUNS = """
CREATE TABLE IF NOT EXISTS pipeline_runs (
    run_id          TEXT PRIMARY KEY,
    date_donnees    TEXT,
    mode            TEXT,
    statut          TEXT CHECK (statut IN ('EN_COURS', 'OK', 'DEGRADE', 'KO')),
    debut           TEXT,
    fin             TEXT,
    duree_s         REAL,
    retries         INTEGER,
    total_api       INTEGER,
    extraites       INTEGER,
    quarantaine     INTEGER,
    doublons_lot    INTEGER,
    inserees        INTEGER,
    doublons_evites INTEGER,
    completude      REAL,
    fichier_excel   TEXT,
    sha256_excel    TEXT,
    message         TEXT
)
"""

DDL_TACHES = """
CREATE TABLE IF NOT EXISTS run_taches (
    run_id     TEXT NOT NULL,
    task_id    TEXT NOT NULL,
    tentatives INTEGER NOT NULL,
    PRIMARY KEY (run_id, task_id)
)
"""

CHAMPS = ["date_donnees", "mode", "statut", "debut", "fin", "duree_s", "retries",
          "total_api", "extraites", "quarantaine", "doublons_lot", "inserees",
          "doublons_evites", "completude", "fichier_excel", "sha256_excel", "message"]


def maintenant():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def creer_tables(conn):
    conn.execute(text(DDL_RUNS))
    conn.execute(text(DDL_TACHES))


def enregistrer(engine, run_id, **valeurs):
    """Crée ou complète la ligne du run (seuls les champs fournis sont modifiés)."""
    valeurs = {k: v for k, v in valeurs.items() if k in CHAMPS}
    with engine.begin() as conn:
        creer_tables(conn)
        conn.execute(text("INSERT OR IGNORE INTO pipeline_runs (run_id) VALUES (:run_id)"),
                     {"run_id": run_id})
        if valeurs:
            affectations = ", ".join(f"{k} = :{k}" for k in valeurs)
            conn.execute(text(f"UPDATE pipeline_runs SET {affectations} WHERE run_id = :run_id"),
                         {"run_id": run_id, **valeurs})


def demarrer(engine, run_id, date_donnees, mode):
    """Appelé par la première tâche : ne réécrit pas l'heure de début lors d'un retry."""
    with engine.begin() as conn:
        creer_tables(conn)
        conn.execute(text(
            "INSERT OR IGNORE INTO pipeline_runs (run_id, date_donnees, mode, statut, debut) "
            "VALUES (:run_id, :date, :mode, 'EN_COURS', :debut)"),
            {"run_id": run_id, "date": date_donnees, "mode": mode, "debut": maintenant()})


def noter_tentative(engine, run_id, task_id, tentative):
    with engine.begin() as conn:
        creer_tables(conn)
        conn.execute(text(
            "INSERT INTO run_taches (run_id, task_id, tentatives) VALUES (:r, :t, :n) "
            "ON CONFLICT(run_id, task_id) DO UPDATE SET tentatives = MAX(tentatives, excluded.tentatives)"),
            {"r": run_id, "t": task_id, "n": int(tentative or 1)})


def nb_retries(engine, run_id):
    with engine.begin() as conn:
        creer_tables(conn)
        return conn.execute(text(
            "SELECT COALESCE(SUM(tentatives - 1), 0) FROM run_taches WHERE run_id = :r"),
            {"r": run_id}).scalar_one()


def lire(engine, run_id):
    with engine.begin() as conn:
        creer_tables(conn)
        ligne = conn.execute(text("SELECT * FROM pipeline_runs WHERE run_id = :r"),
                             {"r": run_id}).mappings().first()
        return dict(ligne) if ligne else {}


def cloturer(engine, run_id, statut, **valeurs):
    """Fixe le statut final, l'heure de fin, la durée et le nombre de retries."""
    run = lire(engine, run_id)
    fin = datetime.now(timezone.utc)
    duree = None
    if run.get("debut"):
        duree = round((fin - datetime.fromisoformat(run["debut"])).total_seconds(), 1)
    enregistrer(engine, run_id, statut=statut, fin=fin.isoformat(timespec="seconds"),
                duree_s=duree, retries=nb_retries(engine, run_id), **valeurs)
    return lire(engine, run_id)


def dernier_run_ok(engine, avant_date):
    """Dernier run OK sur une date de données antérieure (pour le mode dégradé)."""
    with engine.begin() as conn:
        creer_tables(conn)
        ligne = conn.execute(text(
            "SELECT * FROM pipeline_runs WHERE statut = 'OK' AND date_donnees < :d "
            "AND fichier_excel IS NOT NULL ORDER BY date_donnees DESC, fin DESC LIMIT 1"),
            {"d": avant_date}).mappings().first()
        return dict(ligne) if ligne else None


def historique(engine, limite=15):
    with engine.begin() as conn:
        creer_tables(conn)
        return [dict(r) for r in conn.execute(text(
            "SELECT date_donnees, statut, duree_s, retries, total_api, inserees, "
            "doublons_evites, completude, message FROM pipeline_runs "
            "ORDER BY date_donnees DESC, COALESCE(fin, debut) DESC LIMIT :n"),
            {"n": limite}).mappings()]
