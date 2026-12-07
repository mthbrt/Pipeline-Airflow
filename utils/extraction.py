"""E de ETL : tâche extract."""
import json
import os

from utils.api import appeler_api
from utils.base import executer_sql
from utils.config import CHAMBRES, DATA, MODE, STAGING
from utils.journal import log, sha256


def extract(ds):
    """Les décisions d'un seul jour (extraction incrémentale), copiées dans staging/."""
    if MODE == "mock":
        chemin_mock = os.path.join(DATA, f"export_{ds}.json")
        if not os.path.exists(chemin_mock):
            log.warning(f"EXTRACT {ds} | pas de fichier data/export_{ds}.json : aucune décision")
            chemin_mock = os.path.join(DATA, "no_data.json")
        with open(chemin_mock, encoding="utf-8") as f:
            reponse = json.load(f)
    else:
        reponse = appeler_api("/export", params={
            "jurisdiction": "cc", "chamber": list(CHAMBRES), "date_type": "creation",
            "date_start": ds, "date_end": ds, "batch": 0, "batch_size": 1000})

    decisions = reponse.get("results", [])
    for decision in decisions:                  # minimisation : pas de texte intégral
        for cle in ("text", "zones", "highlights", "files"):
            decision.pop(cle, None)

    chemin = os.path.join(STAGING, f"{ds}.json")
    with open(chemin, "w", encoding="utf-8") as f:
        json.dump(reponse, f, ensure_ascii=False, indent=1)

    total = reponse.get("total", len(decisions))
    log.info(f"EXTRACT {ds} | annoncées par l'API={total} | reçues={len(decisions)} | sha256={sha256(chemin)}")
    if total != len(decisions):                 # contrôle après l'étape
        log.warning(f"CONTRÔLE extract {ds} | l'API annonçait {total} décisions, {len(decisions)} reçues")
    executer_sql("UPDATE runs SET total_api = :total, extraites = :recues WHERE date_donnees = :ds",
                 total=total, recues=len(decisions), ds=ds)
