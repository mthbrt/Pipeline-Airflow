"""Démo du cas « Ventes doubles ». Lancer : python demo_ventes_doubles.py

On charge deux fois les mêmes 14 décisions, dans une base en mémoire
(data_warehouse.sqlite n'est pas modifiée) :
  1) avec notre load (on ignore les id déjà en base) -> 14 puis 14 lignes
  2) avec un to_sql(if_exists="append") naïf    -> 14 puis 28 lignes
"""
import json
import os

from sqlalchemy import create_engine, text

from utils import base
from utils.chargement import load
from utils.config import DATA
from utils.transformation import aplatir, transform

base.engine = create_engine("sqlite://")
with open(os.path.join(DATA, "export_2026-12-08.json"), encoding="utf-8") as f:
    propre, _, _ = transform(aplatir(json.load(f), "2026-12-08"))

print("1) Notre load (on ignore les id déjà en base), lancé deux fois :")
for essai in (1, 2):
    bilan = load(propre)
    print(f"   run {essai} : {bilan['avant']} -> {bilan['apres']} lignes en base, "
          f"{bilan['doublons_evites']} doublons évités")

print('2) Load naïf to_sql(if_exists="append"), lancé deux fois :')
for essai in (1, 2):
    propre.to_sql("decisions_naif", base.engine, if_exists="append", index=False)
    with base.engine.connect() as conn:
        lignes = conn.execute(text("SELECT COUNT(*) FROM decisions_naif")).scalar()
    print(f"   run {essai} : {lignes} lignes en base")
