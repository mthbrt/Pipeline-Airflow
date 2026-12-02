"""Tests unitaires de l'étape transform (TD2 6.3)."""
import json

import pandas as pd

from veille_juri import etl


def test_transform_renvoie_un_dataframe_minimise(donnees_transformees, extraction):
    df, _ = donnees_transformees
    assert isinstance(df, pd.DataFrame)
    assert list(df.columns) == etl.COLONNES
    brut = json.load(open(extraction["staging"], encoding="utf-8"))["results"][0]
    assert "text" not in brut            # texte intégral retiré dès l'extraction
    assert "text" not in df.columns


def test_quarantaine_et_deduplication(donnees_transformees, dossiers):
    df, stats = donnees_transformees
    assert stats == {"valides": 14, "quarantaine": 2, "doublons_lot": 1}
    assert df["id"].is_unique
    journal = (dossiers / "logs_dir" / "quarantine.log").read_text(encoding="utf-8")
    assert "date de décision invalide" in journal
    assert "chambre hors périmètre (soc)" in journal


def test_perimetre_et_valeurs(donnees_transformees):
    df, _ = donnees_transformees
    assert set(df["chambre"]) <= {"civ1", "civ2"}
    assert df["sommaire"].notna().all()
    assert df["date_decision"].notna().all()


def test_normalisation_des_dates():
    assert etl.normaliser_date("2026-12-08") == "2026-12-08"
    assert etl.normaliser_date("2026-12-08T00:00:00Z") == "2026-12-08"
    assert etl.normaliser_date("08/12/2026") == "2026-12-08"
    assert etl.normaliser_date("2026-13-45") is None
    assert etl.normaliser_date(None) is None


def test_json_imbrique_lu_avec_get():
    ligne = etl.aplatir({"id": "x", "chamber": "civ2", "decision_date": "2026-12-08",
                         "contested": {"title": "CA Poitiers"}, "publication": ["b"]}, "2026-12-08")
    assert ligne["decision_attaquee"] == "CA Poitiers"
    assert ligne["bulletin"] is True
    assert etl.aplatir({"id": "y"}, "2026-12-08")["decision_attaquee"] == ""


def test_lien_reel_mais_pas_pour_les_decisions_fictives():
    reel = etl.aplatir({"id": "6079a8a19ba5988459c4a6a0"}, "2026-12-08")["url"]
    assert reel == "https://www.courdecassation.fr/decision/6079a8a19ba5988459c4a6a0"
    assert etl.aplatir({"id": "mock-20261208-001"}, "2026-12-08")["url"] == ""
