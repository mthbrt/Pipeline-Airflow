"""Tests du pipeline. Lancer avec la commande : pytest"""
import json
import os

import pandas as pd
import pytest
from sqlalchemy import create_engine, text

from utils import base
from utils.chargement import load
from utils.config import COLONNES, DATA
from utils.transformation import aplatir, normaliser_date, transform


def lire(nom):
    with open(os.path.join(DATA, nom), encoding="utf-8") as f:
        return json.load(f)


@pytest.fixture()
def brut():
    """Le 08/12 contient 17 décisions dont 1 date invalide, 1 chambre sociale et 1 doublon."""
    return aplatir(lire("export_2026-12-08.json"), "2026-12-08")


@pytest.fixture()
def base_vide(tmp_path, monkeypatch):
    """Base SQLite temporaire : les tests ne touchent pas data_warehouse.sqlite."""
    monkeypatch.setattr(base, "engine", create_engine(f"sqlite:///{tmp_path}/test.sqlite"))


def test_transform_renvoie_un_dataframe(brut):
    propre, _, _ = transform(brut)
    assert isinstance(propre, pd.DataFrame)
    assert "text" not in propre.columns          # pas de texte intégral (minimisation)


def test_quarantaine_et_doublons(brut):
    propre, nb_quarantaine, nb_doublons = transform(brut)
    assert len(brut) == 17
    assert len(propre) == 14
    assert nb_quarantaine == 2
    assert nb_doublons == 1
    assert propre["id"].is_unique
    assert propre["chambre"].isin(["civ1", "civ2"]).all()
    assert propre["date_decision"].notna().all()


def test_normalisation_des_dates():
    assert normaliser_date("2026-12-08") == "2026-12-08"
    assert normaliser_date("08/12/2026") == "2026-12-08"
    assert normaliser_date("2026-13-45") is None


def test_bout_en_bout_aucune_perte(brut, base_vide):
    """Ce qui est relu en base est égal au DataFrame transformé (equals) : rien ne se perd."""
    propre, _, _ = transform(brut)
    load(propre)
    with base.engine.connect() as conn:
        relu = pd.read_sql_query(text("SELECT * FROM decisions ORDER BY id"), conn)
    relu["bulletin"] = relu["bulletin"].astype(bool)
    assert relu.equals(propre.sort_values("id").reset_index(drop=True))


def test_relance_sans_doublon(brut, base_vide):
    """Cas « Ventes doubles » : relancer le même jour ne duplique rien."""
    propre, _, _ = transform(brut)
    premier = load(propre)
    second = load(propre)
    assert premier["inserees"] == 14
    assert second == {"avant": 14, "apres": 14, "inserees": 0, "doublons_evites": 14}


def test_aucune_donnee(base_vide):
    """Jeu de données sans aucune ligne."""
    propre, nb_quarantaine, nb_doublons = transform(aplatir(lire("no_data.json"), "2026-12-06"))
    assert propre.empty
    assert list(propre.columns) == COLONNES
    assert load(propre)["apres"] == 0
