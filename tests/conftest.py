"""Fixtures communes (TD2 6.3 : décorateur @pytest.fixture)."""
import logging
import sys
from pathlib import Path

import pytest
from sqlalchemy import create_engine

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from veille_juri import config, etl  # noqa: E402
from veille_juri.api import JudilibreClient  # noqa: E402

JOUR_DEMO = "2026-12-08"


@pytest.fixture()
def log():
    return logging.LoggerAdapter(logging.getLogger("tests"), {"run_id": "test"})


@pytest.fixture()
def dossiers(tmp_path, monkeypatch):
    """Isole staging/, logs/ et output/ dans un dossier temporaire."""
    for nom in ("STAGING_DIR", "LOGS_DIR", "OUTPUT_DIR"):
        monkeypatch.setattr(config, nom, tmp_path / nom.lower())
    return tmp_path


@pytest.fixture()
def client_mock(log):
    return JudilibreClient(mode="mock", logger=log)


@pytest.fixture()
def moteur(tmp_path):
    return create_engine(f"sqlite:///{tmp_path / 'test.sqlite'}")


@pytest.fixture()
def extraction(client_mock, dossiers, log):
    return etl.extract(client_mock, JOUR_DEMO, log)


@pytest.fixture()
def donnees_transformees(extraction, dossiers, log):
    """Données du jour de démo après extract + transform."""
    df, stats = etl.transform(extraction["staging"], JOUR_DEMO, "test", log)
    return df, stats
