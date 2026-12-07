"""T de ETL : aplatissement du JSON, règles de qualité, quarantaine, doublons du lot."""
import json
import os
from datetime import datetime

import pandas as pd

from utils.base import executer_sql
from utils.config import CHAMBRES, COLONNES, STAGING
from utils.journal import log, log_quarantaine


def lien(identifiant):
    """Lien vers la décision. Aucun lien pour les décisions fictives du mode mock."""
    if not identifiant or str(identifiant).startswith("mock-"):
        return ""
    return f"https://www.courdecassation.fr/decision/{identifiant}"


def aplatir(reponse, ds):
    """JSON imbriqué -> liste de listes -> DataFrame, avec .get()."""
    lignes = []
    for d in reponse.get("results", []):
        lignes.append([
            d.get("id"),
            d.get("decision_date"),
            d.get("chamber"),
            d.get("number", ""),
            d.get("solution", ""),
            "b" in (d.get("publication") or []),    # publiée au Bulletin = à lire en priorité
            d.get("summary", ""),
            ", ".join(d.get("themes") or []),
            (d.get("contested") or {}).get("title", ""),
            lien(d.get("id")),
            ds,
        ])
    return pd.DataFrame(lignes, columns=COLONNES)


def normaliser_date(valeur):
    """AAAA-MM-JJ ou JJ/MM/AAAA -> AAAA-MM-JJ. None si la date est invalide."""
    for format_date in ("%Y-%m-%d", "%d/%m/%Y"):
        try:
            return datetime.strptime(str(valeur)[:10], format_date).strftime("%Y-%m-%d")
        except ValueError:
            pass
    return None


def raison_rejet(ligne):
    """Règles de validité d'une décision. Renvoie la raison du rejet, ou "" si elle est valide."""
    if pd.isna(ligne["id"]):
        return "identifiant manquant"
    if pd.isna(ligne["date_decision"]):
        return "date de décision invalide"
    if ligne["chambre"] not in CHAMBRES:
        return "chambre hors périmètre"
    return ""


def transform(df):
    """Normaliser les dates, mettre en quarantaine les lignes invalides, dédoublonner."""
    log.debug(f"TRANSFORM | dimension avant : {df.shape}")
    df = df.copy()
    df["date_decision"] = df["date_decision"].apply(normaliser_date)

    # Quarantaine : on isole et on journalise les lignes invalides au lieu de les supprimer en silence.
    df["raison"] = [raison_rejet(ligne) for _, ligne in df.iterrows()]
    quarantaine = df.loc[df["raison"] != ""]
    for _, ligne in quarantaine.iterrows():         # logs propres : id et raison seulement
        log_quarantaine.warning(f"{ligne['date_export']} | id={ligne['id']} | {ligne['raison']}")
    df = df.loc[df["raison"] == "", COLONNES]

    nb_doublons = int(df.duplicated("id").sum())
    df = df.drop_duplicates("id")

    log.info(f"TRANSFORM | valides={len(df)} | quarantaine={len(quarantaine)} | doublons du lot={nb_doublons}")
    log.debug(f"TRANSFORM | dimension après : {df.shape}")
    return df, len(quarantaine), nb_doublons


def tache_transform(ds):
    """Tâche transform. Relit la copie brute de staging/ : on peut rejouer cette étape
    sans rappeler l'API."""
    with open(os.path.join(STAGING, f"{ds}.json"), encoding="utf-8") as f:
        brut = aplatir(json.load(f), ds)
    propre, nb_quarantaine, nb_doublons = transform(brut)
    propre.to_csv(os.path.join(STAGING, f"{ds}_propre.csv"), sep=";", index=False)
    executer_sql("UPDATE runs SET quarantaine = :q, doublons_lot = :d WHERE date_donnees = :ds",
                 q=nb_quarantaine, d=nb_doublons, ds=ds)
