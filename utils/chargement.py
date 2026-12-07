"""L de ETL : chargement idempotent en base (risque 1 : doublons et perte)."""
import os

import pandas as pd
from sqlalchemy import text

from utils import base
from utils.base import creer_tables, executer_sql, lire_sql
from utils.config import STAGING
from utils.journal import log


def load(df):
    """Chargement idempotent (cas « Ventes doubles ») : on n'insère que les décisions
    dont l'id n'est pas déjà en base. Le tout dans une transaction."""
    creer_tables()
    with base.engine.begin() as conn:
        deja_en_base = pd.read_sql_query(text("SELECT id FROM decisions"), conn)["id"]
        nouvelles = df.loc[~df["id"].isin(deja_en_base)]
        nouvelles.to_sql("decisions", conn, if_exists="append", index=False)
        apres = conn.execute(text("SELECT COUNT(*) FROM decisions")).scalar()
    return {"avant": len(deja_en_base), "apres": apres,
            "inserees": len(nouvelles), "doublons_evites": len(df) - len(nouvelles)}


def tache_load(ds):
    """Tâche load : charge le CSV nettoyé, écrit le BILAN et rapproche source et cible."""
    df = pd.read_csv(os.path.join(STAGING, f"{ds}_propre.csv"), sep=";", keep_default_na=False)
    bilan = load(df)
    log.info(f"BILAN {ds} | extraites={len(df)} | insérées={bilan['inserees']} | "
             f"doublons évités={bilan['doublons_evites']} | lignes en base {bilan['avant']} -> {bilan['apres']}")
    # Rapprochement source / cible
    en_base = lire_sql("SELECT COUNT(*) AS n FROM decisions WHERE date_export = :ds", ds=ds)["n"][0]
    if en_base != len(df):
        log.warning(f"CONTRÔLE load {ds} | {len(df)} décisions à charger, {en_base} en base pour ce jour")
    executer_sql("UPDATE runs SET inserees = :i, doublons_evites = :d WHERE date_donnees = :ds",
                 i=bilan["inserees"], d=bilan["doublons_evites"], ds=ds)
