"""Tests de bout en bout (TD2 6.1, fonction equals) et risque n°2 (panne)."""
import shutil
from pathlib import Path

import pandas as pd
import pytest
from openpyxl import load_workbook
from sqlalchemy import text

from veille_juri import config, etl, rapport, runs
from veille_juri.api import ApiIndisponible, JudilibreClient

JOUR_DEMO = "2026-12-08"


def test_no_data(dossiers, log, tmp_path):
    """Jeu sans aucune décision : DataFrame vide mais avec les bonnes colonnes."""
    staging = tmp_path / "no_data.json"
    shutil.copy(config.MOCK_DIR / "no_data.json", staging)
    df, stats = etl.transform(staging, "2026-12-06", "test", log)
    attendu = pd.DataFrame(columns=etl.COLONNES)
    assert df.equals(attendu)
    assert stats == {"valides": 0, "quarantaine": 0, "doublons_lot": 0}


def test_donnees_chargees_egales_aux_donnees_transformees(donnees_transformees, moteur, log):
    """Aucune donnée perdue ni modifiée entre transform et load."""
    df, _ = donnees_transformees
    etl.load(df, moteur, "run_1", log)
    with moteur.connect() as conn:
        lu = pd.read_sql(text(f"SELECT {', '.join(etl.COLONNES)} FROM decisions ORDER BY id"), conn)
    lu["bulletin"] = lu["bulletin"].astype(bool)
    attendu = df.sort_values("id").reset_index(drop=True)
    assert lu.astype(str).equals(attendu.astype(str))


def test_aller_retour_staging(donnees_transformees, extraction):
    """Le fichier intermédiaire relu par la tâche load est identique au DataFrame transformé."""
    df, _ = donnees_transformees
    chemin = etl.sauver_propre(df, Path(extraction["staging"]), JOUR_DEMO)
    relu = etl.lire_propre(chemin)
    assert relu.astype(str).equals(df.astype(str))


def test_excel_trois_onglets(donnees_transformees, extraction, moteur, log):
    df, tra = donnees_transformees
    loa = etl.load(df, moteur, "run_1", log)
    runs.demarrer(moteur, "run_1", JOUR_DEMO, "mock")
    run = runs.cloturer(moteur, "run_1", "OK")
    infos = rapport.construire_excel(moteur, JOUR_DEMO, run, extraction, tra, loa)
    wb = load_workbook(infos["excel"])
    assert wb.sheetnames == ["Synthèse", "Décisions du jour", "Rapport du run"]
    assert infos["nb_decisions"] == 14
    assert len(infos["sha256_excel"]) == 64


def test_panne_api_detectee(log):
    client = JudilibreClient(mode="mock", simuler_panne=True, logger=log)
    assert client.healthcheck() is False
    with pytest.raises(ApiIndisponible):
        client.export(JOUR_DEMO, ["civ1", "civ2"])


def test_mode_degrade_reprend_le_dernier_excel(donnees_transformees, extraction, moteur, log):
    df, tra = donnees_transformees
    loa = etl.load(df, moteur, "run_ok", log)
    runs.demarrer(moteur, "run_ok", JOUR_DEMO, "mock")
    run = runs.cloturer(moteur, "run_ok", "OK")
    infos = rapport.construire_excel(moteur, JOUR_DEMO, run, extraction, tra, loa)
    runs.enregistrer(moteur, "run_ok", fichier_excel=infos["excel"])

    runs.demarrer(moteur, "run_ko", "2026-12-09", "mock")
    run_degrade = runs.cloturer(moteur, "run_ko", "DEGRADE")
    degrade = rapport.construire_excel_degrade(moteur, "2026-12-09", run_degrade)
    assert degrade["source"] == JOUR_DEMO
    bandeau = load_workbook(degrade["excel"])["Synthèse"]["A1"].value
    assert bandeau.startswith("DONNÉES NON À JOUR")
