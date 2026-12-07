"""Traçabilité : les fichiers de log, l'horodatage et les empreintes SHA-256."""
import hashlib
import logging
import os
from datetime import datetime

from utils.config import LOGS


def creer_logger(nom, fichier):
    """Logger qui écrit dans logs/<fichier>.
    Sous Airflow, logging.basicConfig ne marche pas (Airflow a déjà configuré les logs)."""
    logger = logging.getLogger(nom)
    if not logger.handlers:
        handler = logging.FileHandler(os.path.join(LOGS, fichier), encoding="utf-8")
        handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s : %(message)s"))
        logger.addHandler(handler)
        logger.setLevel(logging.INFO)
    return logger


log = creer_logger("veille_juri", "pipeline.log")                 # déroulé de chaque run
log_quarantaine = creer_logger("quarantaine", "quarantine.log")   # lignes rejetées


def maintenant():
    return datetime.now().isoformat(timespec="seconds")


def sha256(chemin):
    """Empreinte SHA-256 d'un fichier : prouve qu'il n'a pas été modifié."""
    with open(chemin, "rb") as f:
        return hashlib.sha256(f.read()).hexdigest()
