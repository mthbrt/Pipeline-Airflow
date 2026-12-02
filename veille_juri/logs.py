"""Journalisation du pipeline (TD2 partie 5, slides 39, 45 et 48).

- Logs horodatés avec un identifiant de run (slide 45).
- Écriture dans logs/pipeline.log en plus de la console / des logs Airflow.
- Filtre qui masque jetons et mots de passe : « des logs propres » (slide 48).
- Fichier séparé logs/quarantine.log pour les lignes écartées (slide 41).
"""
import json
import logging
import re
from datetime import datetime, timezone

from . import config

_MOTIFS_SECRETS = [
    (re.compile(r"(Bearer\s+)[A-Za-z0-9\-._~+/]+=*", re.IGNORECASE), r"\1***"),
    (
        re.compile(
            r"(client_secret|access_token|password|mot_de_passe|apikey|api_key|keyid)"
            r"(['\"]?\s*[:=]\s*['\"]?)[^\s'\",&}]+",
            re.IGNORECASE,
        ),
        r"\1\2***",
    ),
]


def masquer(texte):
    texte = str(texte)
    for motif, remplacement in _MOTIFS_SECRETS:
        texte = motif.sub(remplacement, texte)
    return texte


class MasquerSecrets(logging.Filter):
    """Remplace tout ce qui ressemble à un secret avant écriture du log."""

    def filter(self, record):
        record.msg = masquer(record.getMessage())
        record.args = None
        return True


class RunAdapter(logging.LoggerAdapter):
    def process(self, msg, kwargs):
        return f"[run {self.extra['run_id']}] {msg}", kwargs


def get_logger(run_id="local", logs_dir=None):
    logger = logging.getLogger("veille_juri")
    if not getattr(logger, "_veille_configure", False):
        logger.setLevel(logging.DEBUG)
        logger.addFilter(MasquerSecrets())
        dossier = logs_dir or config.LOGS_DIR
        dossier.mkdir(parents=True, exist_ok=True)
        fichier = logging.FileHandler(dossier / "pipeline.log", encoding="utf-8")
        fichier.setFormatter(logging.Formatter("%(asctime)s | %(levelname)s | %(message)s"))
        logger.addHandler(fichier)
        logger._veille_configure = True
    return RunAdapter(logger, {"run_id": run_id})


def ecrire_quarantaine(entrees, run_id, chemin=None):
    """Ajoute les lignes écartées (id + raison, jamais le contenu) au journal de quarantaine."""
    if not entrees:
        return
    chemin = chemin or (config.LOGS_DIR / "quarantine.log")
    chemin.parent.mkdir(parents=True, exist_ok=True)
    horodatage = datetime.now(timezone.utc).isoformat(timespec="seconds")
    with open(chemin, "a", encoding="utf-8") as f:
        for entree in entrees:
            ligne = {"horodatage": horodatage, "run_id": run_id, **entree}
            f.write(json.dumps(ligne, ensure_ascii=False) + "\n")
