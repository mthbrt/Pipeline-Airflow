"""Base SQLite (data_warehouse.sqlite) : les deux tables et les requêtes paramétrées.

Les autres modules utilisent toujours base.engine (et non une copie) : les tests et
la démo peuvent ainsi remplacer la base par une base temporaire.
"""
import pandas as pd
from sqlalchemy import create_engine, text

from utils.config import BASE_SQLITE

engine = create_engine(f"sqlite:///{BASE_SQLITE}")

# Contraintes : clé primaire sur l'id, CHECK sur la chambre et le statut.
TABLE_DECISIONS = """
CREATE TABLE IF NOT EXISTS decisions (
    id TEXT PRIMARY KEY,
    date_decision TEXT NOT NULL,
    chambre TEXT NOT NULL CHECK (chambre IN ('civ1', 'civ2')),
    numero TEXT, solution TEXT, bulletin INTEGER, sommaire TEXT, themes TEXT,
    decision_attaquee TEXT, url TEXT, date_export TEXT NOT NULL
)"""
# Une ligne par jour de données : sert aux KPI 4 et 5 et à l'historique des runs.
TABLE_RUNS = """
CREATE TABLE IF NOT EXISTS runs (
    date_donnees TEXT PRIMARY KEY,
    statut TEXT CHECK (statut IN ('EN COURS', 'OK', 'DÉGRADÉ', 'KO')),
    tentatives_api INTEGER, total_api INTEGER, extraites INTEGER, quarantaine INTEGER,
    doublons_lot INTEGER, inserees INTEGER, doublons_evites INTEGER, debut TEXT, fin TEXT
)"""


def executer_sql(requete, **valeurs):
    """Requête paramétrée (les valeurs passent par :nom, jamais dans le texte SQL),
    dans une transaction : tout est écrit, ou rien."""
    with engine.begin() as conn:
        conn.execute(text(requete), valeurs)


def lire_sql(requete, **valeurs):
    with engine.connect() as conn:
        return pd.read_sql_query(text(requete), conn, params=valeurs)


def creer_tables():
    executer_sql(TABLE_DECISIONS)
    executer_sql(TABLE_RUNS)
