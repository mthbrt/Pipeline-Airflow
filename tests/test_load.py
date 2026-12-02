"""Risque n°1 (Perte / Duplication) : idempotence du chargement."""
import pandas as pd
import pytest
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError

from veille_juri import etl


def compter(moteur, table="decisions"):
    with moteur.connect() as conn:
        return conn.execute(text(f"SELECT COUNT(*) FROM {table}")).scalar_one()


def test_relance_sans_doublon(donnees_transformees, moteur, log):
    df, _ = donnees_transformees
    premier = etl.load(df, moteur, "run_1", log)
    second = etl.load(df, moteur, "run_2", log)
    assert premier["inserees"] == 14 and premier["doublons_evites"] == 0
    assert second["inserees"] == 0 and second["doublons_evites"] == 14
    assert compter(moteur) == 14


def test_load_naif_duplique(donnees_transformees, moteur):
    """Reproduit le cas « Ventes doubles » : c'est ce qu'on évite."""
    df, _ = donnees_transformees
    etl.load_naif(df, moteur)
    assert etl.load_naif(df, moteur) == 28


def test_contrainte_check_refuse_hors_perimetre(donnees_transformees, moteur, log):
    df, _ = donnees_transformees
    intrus = df.head(1).assign(id="intrus", chambre="soc")
    with pytest.raises(IntegrityError):
        etl.load(intrus, moteur, "run_x", log)


def test_rapprochement_detecte_une_perte(log):
    ext = {"total_api": 10, "extraites": 10}
    tra = {"quarantaine": 1, "doublons_lot": 0}
    with pytest.raises(etl.ControleEchoue):
        etl.controle_rapprochement(ext, tra, {"inserees": 7, "doublons_evites": 0}, log)
    etl.controle_rapprochement(ext, tra, {"inserees": 9, "doublons_evites": 0}, log)


def test_lot_vide(moteur, log):
    stats = etl.load(pd.DataFrame(columns=etl.COLONNES), moteur, "run_vide", log)
    assert stats["inserees"] == 0 and stats["apres"] == 0
