"""Fonctions du pipeline de veille jurisprudentielle.

Comme au TD3 (« Créer un répertoire utils... »), ce fichier regroupe les fonctions
appelées par le DAG. Chaque fonction indique la partie du cours dont elle vient.

Les tâches Airflow ne partagent pas d'informations entre elles (TD3 3.4) : elles
communiquent par des fichiers (staging/) et par la base SQLite.
"""
import hashlib
import json
import logging
import os
import shutil
from datetime import datetime

import pandas as pd
import requests
from requests.exceptions import ConnectionError, HTTPError, Timeout
from sqlalchemy import create_engine, text

# ------------------------------------------------------------------ Paramètres
DOSSIER = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA = os.path.join(DOSSIER, "data")          # réponses d'API enregistrées (mode mock)
STAGING = os.path.join(DOSSIER, "staging")    # copie brute de chaque extraction
OUTPUT = os.path.join(DOSSIER, "output")      # fichiers Excel envoyés
LOGS = os.path.join(DOSSIER, "logs")
DERNIER_EXCEL = os.path.join(OUTPUT, "derniere_veille.xlsx")
for dossier in (STAGING, OUTPUT, LOGS):
    os.makedirs(dossier, exist_ok=True)        # TD2 2.3.1 : créer le dossier avec os

# Secrets et réglages : variables d'environnement, jamais dans le code (slide 48).
MODE = os.environ.get("MODE", "mock")          # mock = fichiers de data/ ; piste = vraie API
URL_API = "https://sandbox-api.piste.gouv.fr/cassation/judilibre/v1.0"
URL_JETON = "https://sandbox-oauth.piste.gouv.fr/api/oauth/token"

CHAMBRES = {"civ1": "1re chambre civile", "civ2": "2e chambre civile"}
COLONNES = ["id", "date_decision", "chambre", "numero", "solution", "bulletin",
            "sommaire", "themes", "decision_attaquee", "url", "date_export"]

# TD2 3.1 : un engine SQLAlchemy vers la base SQLite data_warehouse.sqlite
engine = create_engine(f"sqlite:///{os.path.join(DOSSIER, 'data_warehouse.sqlite')}")


# --------------------------------------------------------------------- Logging
def creer_logger(nom, fichier):
    """TD2 partie 5. Sous Airflow, logging.basicConfig est déjà pris par Airflow :
    on ajoute donc nous-mêmes un fichier de logs à notre logger."""
    logger = logging.getLogger(nom)
    if not logger.handlers:
        fichier_log = logging.FileHandler(os.path.join(LOGS, fichier), encoding="utf-8")
        fichier_log.setFormatter(logging.Formatter("%(asctime)s %(levelname)s : %(message)s"))
        logger.addHandler(fichier_log)
        logger.setLevel(logging.INFO)
    return logger


log = creer_logger("veille_juri", "pipeline.log")
log_quarantaine = creer_logger("quarantaine", "quarantine.log")   # slide 41


def maintenant():
    return datetime.now().isoformat(timespec="seconds")


def sha256(chemin):
    """Empreinte SHA-256 d'un fichier (slides 5 et 48)."""
    with open(chemin, "rb") as f:
        return hashlib.sha256(f.read()).hexdigest()


# ---------------------------------------------------------------- Base SQLite
# Contraintes (slide 5) : clé primaire sur l'id, CHECK sur la chambre et le statut.
TABLE_DECISIONS = """
CREATE TABLE IF NOT EXISTS decisions (
    id TEXT PRIMARY KEY,
    date_decision TEXT NOT NULL,
    chambre TEXT NOT NULL CHECK (chambre IN ('civ1', 'civ2')),
    numero TEXT, solution TEXT, bulletin INTEGER, sommaire TEXT, themes TEXT,
    decision_attaquee TEXT, url TEXT, date_export TEXT NOT NULL
)"""
# Un run par jour de données : sert aux KPI 4 et 5 et à l'historique (slide 45).
TABLE_RUNS = """
CREATE TABLE IF NOT EXISTS runs (
    date_donnees TEXT PRIMARY KEY,
    statut TEXT CHECK (statut IN ('EN COURS', 'OK', 'DÉGRADÉ', 'KO')),
    tentatives_api INTEGER, total_api INTEGER, extraites INTEGER, quarantaine INTEGER,
    doublons_lot INTEGER, inserees INTEGER, doublons_evites INTEGER, debut TEXT, fin TEXT
)"""
# Idempotence (slide 39) : si l'id existe déjà, on met à jour au lieu d'insérer.
# Requête paramétrée (slide 48) : les valeurs passent par :nom, jamais dans le texte SQL.
UPSERT = (
    f"INSERT INTO decisions ({', '.join(COLONNES)}) "
    f"VALUES ({', '.join(':' + c for c in COLONNES)}) "
    f"ON CONFLICT(id) DO UPDATE SET "
    + ", ".join(f"{c} = excluded.{c}" for c in COLONNES if c != "id")
)


def creer_tables():
    with engine.begin() as conn:
        conn.execute(text(TABLE_DECISIONS))
        conn.execute(text(TABLE_RUNS))


def enregistrer_run(ds, **valeurs):
    """Crée ou met à jour la ligne du run (les noms de colonnes viennent du code, pas de l'utilisateur)."""
    creer_tables()
    colonnes = ", ".join(valeurs)
    parametres = ", ".join(f":{c}" for c in valeurs)
    mise_a_jour = ", ".join(f"{c} = excluded.{c}" for c in valeurs)
    with engine.begin() as conn:
        conn.execute(text(f"INSERT INTO runs (date_donnees, {colonnes}) VALUES (:ds, {parametres}) "
                          f"ON CONFLICT(date_donnees) DO UPDATE SET {mise_a_jour}"),
                     {"ds": ds, **valeurs})


# ------------------------------------------------------------ API (TD1)
def obtenir_jeton():
    """TD1 7.1 : authentification OAuth2 (client credentials) sur PISTE."""
    reponse = requests.post(URL_JETON, timeout=30, data={
        "grant_type": "client_credentials",
        "client_id": os.environ["PISTE_CLIENT_ID"],
        "client_secret": os.environ["PISTE_CLIENT_SECRET"],
        "scope": "openid",
    })
    reponse.raise_for_status()
    return reponse.json()["access_token"]      # le jeton n'est jamais écrit dans les logs


def appeler_api(route, params=None):
    """TD1 parties 3, 5 et 6 : jeton Bearer dans le headers, timeout, raise_for_status, try/except."""
    entetes = {"Authorization": f"Bearer {obtenir_jeton()}", "accept": "application/json"}
    try:
        reponse = requests.get(URL_API + route, params=params, headers=entetes, timeout=30)
        reponse.raise_for_status()
    except HTTPError as err:
        log.error(f"API {route} | erreur HTTP {err.response.status_code}")
        raise
    except (ConnectionError, Timeout) as err:
        log.error(f"API {route} | serveur injoignable ({type(err).__name__})")
        raise
    return reponse.json()


def api_disponible():
    if MODE == "mock":
        return os.environ.get("SIMULER_PANNE") != "1"
    try:
        appeler_api("/healthcheck")
        return True
    except (HTTPError, ConnectionError, Timeout):
        return False


# ------------------------------------------------------------ Tâches du DAG
def check_api(ds, ti):
    """Branchement (TD3 3.7) avec retries (cas « Météo capricieuse », slide 56).

    Tant qu'il reste des essais, on lève une erreur : Airflow réessaie plus tard,
    avec un délai croissant. Au dernier essai, on choisit la branche dégradée
    pour que le pipeline fonctionne quand même.
    """
    if ti.try_number == 1:
        creer_tables()
        with engine.begin() as conn:
            conn.execute(text("DELETE FROM runs WHERE date_donnees = :ds"), {"ds": ds})
        enregistrer_run(ds, statut="EN COURS", debut=maintenant())
    enregistrer_run(ds, tentatives_api=ti.try_number)

    if api_disponible():
        log.info(f"CHECK_API {ds} | API disponible (tentative {ti.try_number})")
        return "extract"
    if ti.try_number <= ti.max_tries:
        log.warning(f"CHECK_API {ds} | API indisponible (tentative {ti.try_number}), Airflow va réessayer")
        raise Exception("API indisponible")
    log.error(f"CHECK_API {ds} | API toujours indisponible après {ti.try_number} tentatives : mode dégradé")
    return "alerte_api_down"


def extract(ds):
    """E de ETL. Extraction incrémentale (un jour) et zone de staging (slide 15)."""
    if MODE == "mock":
        try:
            with open(os.path.join(DATA, f"export_{ds}.json"), encoding="utf-8") as f:
                reponse = json.load(f)
        except FileNotFoundError:                       # TD2 5.0.1 : FileNotFoundError
            log.warning(f"EXTRACT {ds} | pas de fichier data/export_{ds}.json : aucune décision")
            with open(os.path.join(DATA, "no_data.json"), encoding="utf-8") as f:
                reponse = json.load(f)
    else:
        reponse = appeler_api("/export", params={
            "jurisdiction": "cc", "chamber": list(CHAMBRES), "date_type": "creation",
            "date_start": ds, "date_end": ds, "batch_size": 1000})

    decisions = reponse.get("results", [])
    for decision in decisions:                          # minimisation (slide 48) :
        for cle in ("text", "zones", "highlights", "files"):
            decision.pop(cle, None)                     # pas de texte intégral

    chemin = os.path.join(STAGING, f"{ds}.json")
    with open(chemin, "w", encoding="utf-8") as f:
        json.dump(reponse, f, ensure_ascii=False, indent=1)

    total = reponse.get("total", len(decisions))
    log.info(f"EXTRACT {ds} | annoncées par l'API={total} | reçues={len(decisions)} | sha256={sha256(chemin)}")
    if total != len(decisions):                         # contrôle après l'étape (slide 39)
        log.warning(f"CONTRÔLE extract {ds} | l'API annonçait {total} décisions, {len(decisions)} reçues")
    enregistrer_run(ds, total_api=total, extraites=len(decisions))


def lien(identifiant):
    """Lien vers la décision. Aucun lien pour les décisions fictives du mode mock."""
    if not identifiant or str(identifiant).startswith("mock-"):
        return ""
    return f"https://www.courdecassation.fr/decision/{identifiant}"


def aplatir(reponse, ds):
    """TD2 4.2 : JSON imbriqué -> liste de listes -> DataFrame, avec .get()."""
    lignes = []
    for d in reponse.get("results", []):
        lignes.append([
            d.get("id"),
            d.get("decision_date"),
            d.get("chamber"),
            d.get("number", ""),
            d.get("solution", ""),
            "b" in (d.get("publication") or []),        # publiée au Bulletin = à lire en priorité
            d.get("summary", ""),
            ", ".join(d.get("themes") or []),
            (d.get("contested") or {}).get("title", ""),
            lien(d.get("id")),
            ds,
        ])
    return pd.DataFrame(lignes, columns=COLONNES)


def normaliser_date(valeur):
    """Normalisation des dates (slide 16) : AAAA-MM-JJ ou JJ/MM/AAAA -> AAAA-MM-JJ, None si invalide."""
    for format_date in ("%Y-%m-%d", "%d/%m/%Y"):
        try:
            return datetime.strptime(str(valeur)[:10], format_date).strftime("%Y-%m-%d")
        except ValueError:
            pass
    return None


def transform(df):
    """T de ETL : normaliser, mettre en quarantaine les lignes invalides, dédoublonner."""
    log.debug(f"TRANSFORM | dimension avant : {df.shape}")
    df = df.copy()
    df["date_decision"] = df["date_decision"].apply(normaliser_date)

    # Quarantaine (slide 41) : on isole et on journalise au lieu de supprimer en silence.
    raison = pd.Series("", index=df.index)
    raison[df["id"].isna()] = "identifiant manquant"
    raison[df["date_decision"].isna()] = "date de décision invalide"
    raison[~df["chambre"].isin(list(CHAMBRES))] = "chambre hors périmètre"
    quarantaine = df.loc[raison != ""]
    for i, ligne in quarantaine.iterrows():           # logs propres : id et raison seulement
        log_quarantaine.warning(f"{ligne['date_export']} | id={ligne['id']} | {raison[i]}")
    df = df.loc[raison == ""]

    nb_doublons = int(df.duplicated("id").sum())      # déduplication (slide 16)
    df = df.drop_duplicates("id")

    log.info(f"TRANSFORM | valides={len(df)} | quarantaine={len(quarantaine)} | doublons du lot={nb_doublons}")
    log.debug(f"TRANSFORM | dimension après : {df.shape}")
    return df, len(quarantaine), nb_doublons


def tache_transform(ds):
    """Lit la copie brute du staging : on peut rejouer cette étape sans rappeler l'API."""
    with open(os.path.join(STAGING, f"{ds}.json"), encoding="utf-8") as f:
        brut = aplatir(json.load(f), ds)
    propre, nb_quarantaine, nb_doublons = transform(brut)
    propre.to_csv(os.path.join(STAGING, f"{ds}_propre.csv"), sep=";", index=False)
    enregistrer_run(ds, quarantaine=nb_quarantaine, doublons_lot=nb_doublons)


def load(df):
    """L de ETL : chargement incrémental idempotent, dans une transaction (slides 5 et 39)."""
    creer_tables()
    with engine.begin() as conn:                      # tout est écrit, ou rien
        avant = conn.execute(text("SELECT COUNT(*) FROM decisions")).scalar()
        if len(df):
            conn.execute(text(UPSERT), df.to_dict("records"))
        apres = conn.execute(text("SELECT COUNT(*) FROM decisions")).scalar()
    inserees = apres - avant
    return {"avant": avant, "apres": apres, "inserees": inserees, "doublons_evites": len(df) - inserees}


def tache_load(ds):
    df = pd.read_csv(os.path.join(STAGING, f"{ds}_propre.csv"), sep=";", keep_default_na=False)
    bilan = load(df)
    log.info(f"BILAN {ds} | extraites={len(df)} | insérées={bilan['inserees']} | "
             f"doublons évités={bilan['doublons_evites']} | lignes en base {bilan['avant']} -> {bilan['apres']}")
    # Rapprochement source / cible (slide 39)
    with engine.connect() as conn:
        en_base = conn.execute(text("SELECT COUNT(*) FROM decisions WHERE date_export = :ds"), {"ds": ds}).scalar()
    if en_base != len(df):
        log.warning(f"CONTRÔLE load {ds} | {len(df)} décisions à charger, {en_base} en base pour ce jour")
    enregistrer_run(ds, inserees=bilan["inserees"], doublons_evites=bilan["doublons_evites"])


def build_excel(ds):
    """Excel de 3 onglets avec les 5 KPI (to_excel, TD2 2.3)."""
    enregistrer_run(ds, statut="OK", fin=maintenant())
    with engine.connect() as conn:
        jour = pd.read_sql_query(text(
            "SELECT chambre, numero, solution, bulletin, sommaire, themes, decision_attaquee, url "
            "FROM decisions WHERE date_export = :ds ORDER BY bulletin DESC, chambre"), conn, params={"ds": ds})
        trente_jours = pd.read_sql_query(text(
            "SELECT solution FROM decisions WHERE date_export > date(:ds, '-30 days') AND date_export <= :ds"),
            conn, params={"ds": ds})
        historique = pd.read_sql_query(text("SELECT * FROM runs ORDER BY date_donnees DESC LIMIT 10"), conn)

    # Onglet « Synthèse » : KPI 1 à 3, pour les juristes
    solutions = trente_jours["solution"].str.lower()
    cassations = solutions.str.startswith("cassation").sum()
    rejets = solutions.str.startswith("rejet").sum()
    taux = f"{cassations / (cassations + rejets):.0%}" if cassations + rejets else "pas de données"
    synthese = pd.DataFrame([
        ["KPI 1 - Décisions du jour, 1re chambre civile", int((jour["chambre"] == "civ1").sum())],
        ["KPI 1 - Décisions du jour, 2e chambre civile", int((jour["chambre"] == "civ2").sum())],
        ["KPI 2 - À lire en priorité (publiées au Bulletin)", int(jour["bulletin"].sum())],
        ["KPI 3 - Taux de cassation sur 30 jours", taux],
    ], columns=["Indicateur", "Valeur"])
    if MODE == "mock":
        synthese.loc[len(synthese)] = ["Attention", "Données fictives (mode mock)"]

    # Onglet « Décisions du jour »
    jour["chambre"] = jour["chambre"].map(CHAMBRES)
    jour["bulletin"] = jour["bulletin"].map({1: "OUI", 0: ""})
    jour.columns = ["Chambre", "Numéro", "Solution", "À lire en priorité", "Sommaire",
                    "Thèmes", "Décision attaquée", "Lien"]

    # Onglet « Rapport du run » : KPI 4 (complétude) et 5 (statut), pour la fiabilité
    run = historique.loc[historique["date_donnees"] == ds].iloc[0]
    chargees = run["inserees"] + run["doublons_evites"]
    completude = chargees / run["total_api"] if run["total_api"] else 1
    duree = (datetime.fromisoformat(run["fin"]) - datetime.fromisoformat(run["debut"])).seconds \
        if run["debut"] else ""
    rapport = pd.DataFrame([
        ["Date des données", ds],
        ["KPI 5 - Statut du run", run["statut"]],
        ["KPI 5 - Tentatives d'appel à l'API", run["tentatives_api"]],
        ["KPI 5 - Durée (secondes)", duree],
        ["Décisions annoncées par l'API", run["total_api"]],
        ["Décisions reçues", run["extraites"]],
        ["Mises en quarantaine", run["quarantaine"]],
        ["Doublons dans le lot", run["doublons_lot"]],
        ["Insérées (nouvelles)", run["inserees"]],
        ["Déjà en base (doublons évités)", run["doublons_evites"]],
        ["KPI 4 - Complétude (chargées / annoncées)", f"{completude:.0%}"],
    ], columns=["Indicateur", "Valeur"])

    fichier = os.path.join(OUTPUT, f"veille_juri_{ds}.xlsx")
    with pd.ExcelWriter(fichier) as excel:
        synthese.to_excel(excel, sheet_name="Synthèse", index=False)
        jour.to_excel(excel, sheet_name="Décisions du jour", index=False)
        rapport.to_excel(excel, sheet_name="Rapport du run", index=False)
        historique.to_excel(excel, sheet_name="Rapport du run", index=False, startrow=len(rapport) + 3)
    shutil.copy(fichier, DERNIER_EXCEL)        # dernier Excel valide, envoyé en mode dégradé
    log.info(f"EXCEL {ds} | {fichier} | sha256={sha256(fichier)}")


def alerte_api_down(ds):
    """Branche dégradée : on journalise, on alerte et on renvoie le dernier Excel valide."""
    enregistrer_run(ds, statut="DÉGRADÉ", fin=maintenant())
    if not os.path.exists(DERNIER_EXCEL):
        raise FileNotFoundError("Aucun Excel précédent à envoyer")
    log.error(f"MODE DÉGRADÉ {ds} | données non à jour, envoi du dernier Excel valide")


def simuler_mail(sujet):
    """Remplace l'EmailOperator tant que le compte SEL n'est pas configuré (ENVOI_MAIL=0)."""
    log.info(f"MAIL NON ENVOYÉ (ENVOI_MAIL=0) | sujet : {sujet} | pièce jointe : {DERNIER_EXCEL}")


def echec(context):
    """on_failure_callback : le run passe en KO (KPI 5)."""
    enregistrer_run(context["ds"], statut="KO", fin=maintenant())
