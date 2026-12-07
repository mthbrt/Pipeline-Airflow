"""Paramètres du pipeline : dossiers, mode de fonctionnement, adresses de l'API, périmètre.

Les réglages qui changent d'une machine à l'autre (mode, secrets) viennent des
variables d'environnement, chargées depuis le fichier .env : jamais dans le code.
"""
import os

# ------------------------------------------------------------------ Dossiers
DOSSIER = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA = os.path.join(DOSSIER, "data")          # réponses d'API enregistrées (mode mock)
STAGING = os.path.join(DOSSIER, "staging")    # copie brute de chaque extraction
OUTPUT = os.path.join(DOSSIER, "output")      # fichiers Excel envoyés
LOGS = os.path.join(DOSSIER, "logs")
DERNIER_EXCEL = os.path.join(OUTPUT, "derniere_veille.xlsx")
BASE_SQLITE = os.path.join(DOSSIER, "data_warehouse.sqlite")
for dossier in (STAGING, OUTPUT, LOGS):
    os.makedirs(dossier, exist_ok=True)

# ------------------------------------------------------------------ API Judilibre
MODE = os.environ.get("MODE", "mock")          # mock = fichiers de data/ ; piste = vraie API
URL_API = "https://sandbox-api.piste.gouv.fr/cassation/judilibre/v1.0"
URL_JETON = "https://sandbox-oauth.piste.gouv.fr/api/oauth/token"
NB_ESSAIS = 4                                  # appels à l'API avant de passer en mode dégradé

# ------------------------------------------------------------------ Périmètre
CHAMBRES = {"civ1": "1re chambre civile", "civ2": "2e chambre civile"}
COLONNES = ["id", "date_decision", "chambre", "numero", "solution", "bulletin",
            "sommaire", "themes", "decision_attaquee", "url", "date_export"]
