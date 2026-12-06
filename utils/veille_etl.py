"""Fonctions du pipeline de veille jurisprudentielle, appelées par veille_juri_dag.py.

Comme au TD3, ce fichier est rangé dans un dossier utils. Les tâches Airflow ne
partagent pas d'informations entre elles : elles communiquent par des fichiers
(dossier staging/) et par la base SQLite data_warehouse.sqlite.
"""
import hashlib
import json
import logging
import os
import shutil
import time
from datetime import datetime

import pandas as pd
import requests
from openpyxl.styles import Alignment, Font, PatternFill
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
    os.makedirs(dossier, exist_ok=True)

# Réglages et secrets : variables d'environnement (fichier .env), jamais dans le code.
MODE = os.environ.get("MODE", "mock")          # mock = fichiers de data/ ; piste = vraie API
URL_API = "https://sandbox-api.piste.gouv.fr/cassation/judilibre/v1.0"
URL_JETON = "https://sandbox-oauth.piste.gouv.fr/api/oauth/token"
NB_ESSAIS = 4                                  # appels à l'API avant de passer en mode dégradé

CHAMBRES = {"civ1": "1re chambre civile", "civ2": "2e chambre civile"}
COLONNES = ["id", "date_decision", "chambre", "numero", "solution", "bulletin",
            "sommaire", "themes", "decision_attaquee", "url", "date_export"]

engine = create_engine(f"sqlite:///{os.path.join(DOSSIER, 'data_warehouse.sqlite')}")


# --------------------------------------------------------------------- Logging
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


log = creer_logger("veille_juri", "pipeline.log")
log_quarantaine = creer_logger("quarantaine", "quarantine.log")


def maintenant():
    return datetime.now().isoformat(timespec="seconds")


def sha256(chemin):
    """Empreinte SHA-256 d'un fichier : prouve qu'il n'a pas été modifié."""
    with open(chemin, "rb") as f:
        return hashlib.sha256(f.read()).hexdigest()


# ---------------------------------------------------------------- Base SQLite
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


# ------------------------------------------------------------ API (TD1)
def appeler_api(route, params=None):
    """Jeton OAuth2 sur PISTE, puis appel GET avec le jeton Bearer dans le headers.
    Le jeton n'est jamais écrit dans les logs."""
    jeton = requests.post(URL_JETON, timeout=30, data={
        "grant_type": "client_credentials",
        "client_id": os.environ["PISTE_CLIENT_ID"],
        "client_secret": os.environ["PISTE_CLIENT_SECRET"],
        "scope": "openid",
    })
    jeton.raise_for_status()
    entetes = {"Authorization": f"Bearer {jeton.json()['access_token']}", "accept": "application/json"}
    reponse = requests.get(URL_API + route, params=params, headers=entetes, timeout=30)
    reponse.raise_for_status()
    return reponse.json()


def api_disponible():
    if MODE == "mock":
        return os.environ.get("SIMULER_PANNE") != "1"
    try:
        appeler_api("/healthcheck")
        return True
    except (HTTPError, ConnectionError, Timeout) as err:
        log.warning(f"API injoignable ({type(err).__name__})")
        return False


# ------------------------------------------------------------ Tâches du DAG
def check_api(ds):
    """Branchement (TD3 3.7), cas « Météo capricieuse ».
    Jusqu'à 4 essais avec un délai croissant (10 s, 20 s, 40 s). Si l'API ne répond
    toujours pas, on prend la branche dégradée : le pipeline fonctionne quand même."""
    creer_tables()
    executer_sql("DELETE FROM runs WHERE date_donnees = :ds", ds=ds)
    executer_sql("INSERT INTO runs (date_donnees, statut, debut) VALUES (:ds, 'EN COURS', :debut)",
                 ds=ds, debut=maintenant())

    for essai in range(1, NB_ESSAIS + 1):
        executer_sql("UPDATE runs SET tentatives_api = :essai WHERE date_donnees = :ds", essai=essai, ds=ds)
        if api_disponible():
            log.info(f"CHECK_API {ds} | API disponible (essai {essai})")
            return "extract"
        if essai < NB_ESSAIS:
            attente = 10 * 2 ** (essai - 1)            # 10 s, puis 20 s, puis 40 s
            log.warning(f"CHECK_API {ds} | API indisponible (essai {essai}), nouvel essai dans {attente} s")
            time.sleep(attente)

    log.error(f"CHECK_API {ds} | API toujours indisponible après {NB_ESSAIS} essais : mode dégradé")
    return "alerte_api_down"


def extract(ds):
    """E de ETL : les décisions d'un seul jour (extraction incrémentale), copiées dans staging/."""
    if MODE == "mock":
        chemin_mock = os.path.join(DATA, f"export_{ds}.json")
        if not os.path.exists(chemin_mock):
            log.warning(f"EXTRACT {ds} | pas de fichier data/export_{ds}.json : aucune décision")
            chemin_mock = os.path.join(DATA, "no_data.json")
        with open(chemin_mock, encoding="utf-8") as f:
            reponse = json.load(f)
    else:
        reponse = appeler_api("/export", params={
            "jurisdiction": "cc", "chamber": list(CHAMBRES), "date_type": "creation",
            "date_start": ds, "date_end": ds, "batch": 0, "batch_size": 1000})

    decisions = reponse.get("results", [])
    for decision in decisions:                  # minimisation : pas de texte intégral
        for cle in ("text", "zones", "highlights", "files"):
            decision.pop(cle, None)

    chemin = os.path.join(STAGING, f"{ds}.json")
    with open(chemin, "w", encoding="utf-8") as f:
        json.dump(reponse, f, ensure_ascii=False, indent=1)

    total = reponse.get("total", len(decisions))
    log.info(f"EXTRACT {ds} | annoncées par l'API={total} | reçues={len(decisions)} | sha256={sha256(chemin)}")
    if total != len(decisions):                 # contrôle après l'étape
        log.warning(f"CONTRÔLE extract {ds} | l'API annonçait {total} décisions, {len(decisions)} reçues")
    executer_sql("UPDATE runs SET total_api = :total, extraites = :recues WHERE date_donnees = :ds",
                 total=total, recues=len(decisions), ds=ds)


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
            "b" in (d.get("publication") or []),    # publiée au Bulletin = à lire en priorité
            d.get("summary", ""),
            ", ".join(d.get("themes") or []),
            (d.get("contested") or {}).get("title", ""),
            lien(d.get("id")),
            ds,
        ])
    return pd.DataFrame(lignes, columns=COLONNES)


def normaliser_date(valeur):
    """AAAA-MM-JJ ou JJ/MM/AAAA -> AAAA-MM-JJ. None si la date est invalide."""
    for format_date in ("%Y-%m-%d", "%d/%m/%Y"):
        try:
            return datetime.strptime(str(valeur)[:10], format_date).strftime("%Y-%m-%d")
        except ValueError:
            pass
    return None


def raison_rejet(ligne):
    """Règles de validité d'une décision. Renvoie la raison du rejet, ou "" si elle est valide."""
    if pd.isna(ligne["id"]):
        return "identifiant manquant"
    if pd.isna(ligne["date_decision"]):
        return "date de décision invalide"
    if ligne["chambre"] not in CHAMBRES:
        return "chambre hors périmètre"
    return ""


def transform(df):
    """T de ETL : normaliser les dates, mettre en quarantaine les lignes invalides, dédoublonner."""
    log.debug(f"TRANSFORM | dimension avant : {df.shape}")
    df = df.copy()
    df["date_decision"] = df["date_decision"].apply(normaliser_date)

    # Quarantaine : on isole et on journalise les lignes invalides au lieu de les supprimer en silence.
    df["raison"] = [raison_rejet(ligne) for _, ligne in df.iterrows()]
    quarantaine = df.loc[df["raison"] != ""]
    for _, ligne in quarantaine.iterrows():         # logs propres : id et raison seulement
        log_quarantaine.warning(f"{ligne['date_export']} | id={ligne['id']} | {ligne['raison']}")
    df = df.loc[df["raison"] == "", COLONNES]

    nb_doublons = int(df.duplicated("id").sum())
    df = df.drop_duplicates("id")

    log.info(f"TRANSFORM | valides={len(df)} | quarantaine={len(quarantaine)} | doublons du lot={nb_doublons}")
    log.debug(f"TRANSFORM | dimension après : {df.shape}")
    return df, len(quarantaine), nb_doublons


def tache_transform(ds):
    """Relit la copie brute de staging/ : on peut rejouer cette étape sans rappeler l'API."""
    with open(os.path.join(STAGING, f"{ds}.json"), encoding="utf-8") as f:
        brut = aplatir(json.load(f), ds)
    propre, nb_quarantaine, nb_doublons = transform(brut)
    propre.to_csv(os.path.join(STAGING, f"{ds}_propre.csv"), sep=";", index=False)
    executer_sql("UPDATE runs SET quarantaine = :q, doublons_lot = :d WHERE date_donnees = :ds",
                 q=nb_quarantaine, d=nb_doublons, ds=ds)


def load(df):
    """L de ETL, idempotent (cas « Ventes doubles ») : on n'insère que les décisions
    dont l'id n'est pas déjà en base. Le tout dans une transaction."""
    creer_tables()
    with engine.begin() as conn:
        deja_en_base = pd.read_sql_query(text("SELECT id FROM decisions"), conn)["id"]
        nouvelles = df.loc[~df["id"].isin(deja_en_base)]
        nouvelles.to_sql("decisions", conn, if_exists="append", index=False)
        apres = conn.execute(text("SELECT COUNT(*) FROM decisions")).scalar()
    return {"avant": len(deja_en_base), "apres": apres,
            "inserees": len(nouvelles), "doublons_evites": len(df) - len(nouvelles)}


def tache_load(ds):
    df = pd.read_csv(os.path.join(STAGING, f"{ds}_propre.csv"), sep=";", keep_default_na=False)
    bilan = load(df)
    log.info(f"BILAN {ds} | extraites={len(df)} | insérées={bilan['inserees']} | "
             f"doublons évités={bilan['doublons_evites']} | lignes en base {bilan['avant']} -> {bilan['apres']}")
    # Rapprochement source / cible
    en_base = lire_sql("SELECT COUNT(*) AS n FROM decisions WHERE date_export = :ds", ds=ds)["n"][0]
    if en_base != len(df):
        log.warning(f"CONTRÔLE load {ds} | {len(df)} décisions à charger, {en_base} en base pour ce jour")
    executer_sql("UPDATE runs SET inserees = :i, doublons_evites = :d WHERE date_donnees = :ds",
                 i=bilan["inserees"], d=bilan["doublons_evites"], ds=ds)


# Mise en forme de l'Excel avec openpyxl (le moteur utilisé par pandas.to_excel)
BLEU = PatternFill("solid", fgColor="1F4E78")
BLEU_CLAIR = PatternFill("solid", fgColor="DDEBF7")
JAUNE = PatternFill("solid", fgColor="FFF2CC")
SOURCE = "Source : base Open Data de la Cour de cassation (API Judilibre)"


def en_tete(feuille, ligne):
    """Ligne d'en-tête d'un tableau : texte blanc en gras sur fond bleu."""
    for cellule in feuille[ligne]:
        if cellule.value is not None:
            cellule.font = Font(bold=True, color="FFFFFF")
            cellule.fill = BLEU
            cellule.alignment = Alignment(vertical="center", wrap_text=True)


def largeurs(feuille, colonnes):
    """Largeur de chaque colonne, ex. {"A": 50, "B": 25}."""
    for lettre, largeur in colonnes.items():
        feuille.column_dimensions[lettre].width = largeur


def build_excel(ds):
    """Excel de 3 onglets avec les 5 KPI (to_excel, TD2 2.3), mis en forme avec openpyxl."""
    executer_sql("UPDATE runs SET statut = 'OK', fin = :fin WHERE date_donnees = :ds", fin=maintenant(), ds=ds)
    jour = lire_sql("SELECT date_decision, chambre, numero, solution, bulletin, sommaire, themes, "
                    "decision_attaquee, url FROM decisions WHERE date_export = :ds "
                    "ORDER BY bulletin DESC, chambre", ds=ds)
    trente_jours = lire_sql("SELECT solution FROM decisions "
                            "WHERE date_export > date(:ds, '-30 days') AND date_export <= :ds", ds=ds)
    historique = lire_sql("SELECT date_donnees AS 'Date des données', statut AS 'Statut', "
                          "tentatives_api AS 'Tentatives API', total_api AS 'Annoncées', "
                          "extraites AS 'Reçues', quarantaine AS 'Quarantaine', "
                          "inserees AS 'Insérées', doublons_evites AS 'Doublons évités' "
                          "FROM runs ORDER BY date_donnees DESC LIMIT 10")
    run = lire_sql("SELECT * FROM runs WHERE date_donnees = :ds", ds=ds).iloc[0]

    # Onglet « Synthèse » : KPI 1 à 3, pour les juristes
    solutions = trente_jours["solution"].str.lower()
    cassations = solutions.str.startswith("cassation").sum()
    rejets = solutions.str.startswith("rejet").sum()
    taux = f"{cassations / (cassations + rejets):.0%}" if cassations + rejets else "pas de données"
    synthese = pd.DataFrame([
        ["KPI 1 - Décisions du jour, 1re chambre civile", (jour["chambre"] == "civ1").sum()],
        ["KPI 1 - Décisions du jour, 2e chambre civile", (jour["chambre"] == "civ2").sum()],
        ["KPI 2 - À lire en priorité (publiées au Bulletin)", jour["bulletin"].sum()],
        ["KPI 3 - Taux de cassation sur 30 jours", taux],
    ], columns=["Indicateur", "Valeur"])

    # Onglet « Décisions du jour »
    jour["date_decision"] = pd.to_datetime(jour["date_decision"]).dt.strftime("%d/%m/%Y")
    jour["chambre"] = jour["chambre"].map(CHAMBRES)
    jour["bulletin"] = jour["bulletin"].map({1: "OUI", 0: ""})
    jour.columns = ["Date", "Chambre", "Numéro", "Solution", "À lire en priorité", "Sommaire",
                    "Thèmes", "Décision attaquée", "Lien"]

    # Onglet « Rapport du run » : KPI 4 (complétude) et KPI 5 (statut), pour la fiabilité
    chargees = run["inserees"] + run["doublons_evites"]
    completude = chargees / run["total_api"] if run["total_api"] else 1
    duree = (datetime.fromisoformat(run["fin"]) - datetime.fromisoformat(run["debut"])).seconds
    rapport = pd.DataFrame([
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
    date_fr = datetime.fromisoformat(ds).strftime("%d/%m/%Y")
    with pd.ExcelWriter(fichier) as excel:
        # Les tableaux commencent ligne 3 (startrow=2) : titre en ligne 1
        synthese.to_excel(excel, sheet_name="Synthèse", index=False, startrow=2)
        jour.to_excel(excel, sheet_name="Décisions du jour", index=False)
        rapport.to_excel(excel, sheet_name="Rapport du run", index=False, startrow=2)
        debut_historique = len(rapport) + 6
        historique.to_excel(excel, sheet_name="Rapport du run", index=False, startrow=debut_historique)

        feuille = excel.sheets["Synthèse"]
        feuille["A1"] = f"Veille jurisprudentielle du {date_fr}"
        feuille["A1"].font = Font(bold=True, size=14, color="1F4E78")
        en_tete(feuille, 3)
        for ligne in feuille.iter_rows(min_row=4, max_row=3 + len(synthese)):
            ligne[0].fill = BLEU_CLAIR
            ligne[1].font = Font(bold=True)
            ligne[1].alignment = Alignment(horizontal="center")
        bas = 5 + len(synthese)
        if MODE == "mock":
            feuille.cell(bas, 1, "Attention : données fictives (mode mock)").font = Font(bold=True, color="C00000")
            bas += 1
        feuille.cell(bas, 1, f"{SOURCE}, extraction du {date_fr}").font = Font(italic=True, color="595959")
        largeurs(feuille, {"A": 55, "B": 18})

        feuille = excel.sheets["Décisions du jour"]
        en_tete(feuille, 1)
        largeurs(feuille, {"A": 12, "B": 20, "C": 13, "D": 22, "E": 12, "F": 70, "G": 30, "H": 30, "I": 14})
        for ligne in feuille.iter_rows(min_row=2):
            for cellule in ligne:
                cellule.alignment = Alignment(wrap_text=True, vertical="top")
                if ligne[4].value == "OUI":
                    cellule.fill = JAUNE      # décisions à lire en priorité surlignées
            lien = ligne[8]
            if lien.value:
                lien.hyperlink = lien.value
                lien.value = "Ouvrir"
                lien.font = Font(color="0563C1", underline="single")
        feuille.freeze_panes = "A2"           # l'en-tête reste visible quand on descend
        feuille.auto_filter.ref = feuille.dimensions
        feuille.cell(len(jour) + 3, 1, SOURCE).font = Font(italic=True, color="595959")

        feuille = excel.sheets["Rapport du run"]
        feuille["A1"] = f"Rapport du run du {date_fr}"
        feuille["A1"].font = Font(bold=True, size=14, color="1F4E78")
        en_tete(feuille, 3)
        statut = feuille["B4"]
        statut.font = Font(bold=True, color="FFFFFF")
        statut.fill = PatternFill("solid", fgColor="70AD47" if run["statut"] == "OK" else "C00000")
        feuille.cell(debut_historique, 1, "Historique des 10 derniers runs").font = Font(bold=True, size=12)
        en_tete(feuille, debut_historique + 1)
        largeurs(feuille, {"A": 42, "B": 14, "C": 15, "D": 12, "E": 10, "F": 13, "G": 10, "H": 16})
    shutil.copy(fichier, DERNIER_EXCEL)         # dernier Excel valide, renvoyé en mode dégradé
    log.info(f"EXCEL {ds} | {fichier} | sha256={sha256(fichier)}")


def alerte_api_down(ds):
    """Branche dégradée : on journalise, on alerte et on renvoie le dernier Excel valide."""
    executer_sql("UPDATE runs SET statut = 'DÉGRADÉ', fin = :fin WHERE date_donnees = :ds", fin=maintenant(), ds=ds)
    if not os.path.exists(DERNIER_EXCEL):
        raise FileNotFoundError("Aucun Excel précédent à envoyer : lancer d'abord un run normal")
    log.error(f"MODE DÉGRADÉ {ds} | données non à jour, envoi du dernier Excel valide")


def simuler_mail(sujet):
    """Remplace l'EmailOperator tant que le compte SEL n'est pas configuré (ENVOI_MAIL=0)."""
    log.info(f"MAIL NON ENVOYÉ (ENVOI_MAIL=0) | sujet : {sujet} | pièce jointe : {DERNIER_EXCEL}")


def echec(context):
    """on_failure_callback : le run passe en KO (KPI 5)."""
    executer_sql("UPDATE runs SET statut = 'KO', fin = :fin WHERE date_donnees = :ds",
                 fin=maintenant(), ds=context["ds"])
