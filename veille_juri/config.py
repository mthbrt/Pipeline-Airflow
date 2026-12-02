"""Configuration centrale du pipeline.

Aucun secret n'est écrit dans le code (slide 48 « Secrets hors du code ») :
tout vient soit d'une Variable Airflow, soit d'une variable d'environnement
chargée depuis le fichier .env (listé dans le .gitignore).
"""
import os
import sys
from pathlib import Path

try:
    from dotenv import load_dotenv
except ImportError:  # python-dotenv absent : on lit seulement l'environnement
    load_dotenv = None

PROJECT_DIR = Path(__file__).resolve().parent.parent

if load_dotenv is not None:
    load_dotenv(PROJECT_DIR / ".env", override=False)

STAGING_DIR = PROJECT_DIR / "staging"
OUTPUT_DIR = PROJECT_DIR / "output"
LOGS_DIR = PROJECT_DIR / "logs"
MOCK_DIR = PROJECT_DIR / "mock"

# Périmètre métier : seules les chambres qui concernent la direction juridique.
CHAMBRES = {
    "civ1": "1re chambre civile",
    "civ2": "2e chambre civile",
}

SANDBOX_BASE_URL = "https://sandbox-api.piste.gouv.fr/cassation/judilibre/v1.0"
SANDBOX_TOKEN_URL = "https://sandbox-oauth.piste.gouv.fr/api/oauth/token"


def env(name, default=None):
    """Lit une variable d'environnement (utilisé au parsing du DAG)."""
    valeur = os.environ.get(name)
    return valeur if valeur not in (None, "") else default


def get_setting(name, default=None):
    """Lit un paramètre : Variable Airflow en priorité, puis environnement.

    La Variable Airflow permet de changer le comportement depuis l'UI
    (Admin > Variables) sans toucher au code, par exemple SIMULER_PANNE=true
    ou une fausse JUDILIBRE_BASE_URL pour la démo « Météo capricieuse ».
    """
    if "airflow" in sys.modules:
        try:
            try:
                from airflow.sdk import Variable  # Airflow 3
                valeur = Variable.get(name, default=None)
            except ImportError:
                from airflow.models import Variable  # Airflow 2
                valeur = Variable.get(name, default_var=None)
            if valeur not in (None, ""):
                return valeur
        except Exception:
            pass
    return env(name, default)


def get_bool(name, default=False):
    valeur = get_setting(name)
    if valeur is None:
        return default
    return str(valeur).strip().lower() in ("1", "true", "yes", "oui", "on")


def get_int(name, default):
    try:
        return int(get_setting(name, default))
    except (TypeError, ValueError):
        return default


def database_url():
    return get_setting("DATABASE_URL", f"sqlite:///{PROJECT_DIR / 'data_warehouse.sqlite'}")


def mail_actif():
    """Les mails partent seulement si ENVOI_MAIL=true et qu'un destinataire existe."""
    return str(env("ENVOI_MAIL", "false")).lower() == "true" and bool(destinataires())


def destinataires():
    return [m.strip() for m in env("MAIL_DESTINATAIRES", "").split(",") if m.strip()]
