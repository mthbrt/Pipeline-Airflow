"""Extract / Transform / Load de la veille jurisprudentielle.

Chaque étape journalise ses comptages (slide 39 « Contrôles après chaque étape »)
et renvoie un dictionnaire de statistiques repris dans le « Rapport du run ».
"""
import hashlib
import json
import time
from datetime import date, datetime, timezone

import pandas as pd
import requests
from sqlalchemy import bindparam, text

from . import config
from .logs import ecrire_quarantaine

# Colonnes conservées (minimisation, slides 16 et 48) : pas de texte intégral.
COLONNES = [
    "id", "date_decision", "chambre", "chambre_libelle", "numero", "ecli",
    "formation", "solution", "publication", "bulletin", "sommaire", "themes",
    "decision_attaquee", "url", "date_maj", "date_export",
]

# Champs lourds retirés dès l'extraction : on ne stocke que ce qui sert.
CHAMPS_NON_CONSERVES = ("text", "zones", "highlights", "files")


class ControleEchoue(Exception):
    """Un contrôle d'intégrité a détecté une incohérence : on arrête le run."""


def sha256_fichier(chemin):
    empreinte = hashlib.sha256()
    with open(chemin, "rb") as f:
        for bloc in iter(lambda: f.read(65536), b""):
            empreinte.update(bloc)
    return empreinte.hexdigest()


def purger_staging(staging_dir, jours, log):
    """Supprime les fichiers de staging plus vieux que `jours` (purge à échéance, slide 48)."""
    limite = time.time() - jours * 86400
    for fichier in staging_dir.glob("*.json"):
        if fichier.stat().st_mtime < limite:
            fichier.unlink()
            log.info("Purge staging : %s supprimé (plus de %s jours)", fichier.name, jours)


# =============================================================== EXTRACT
def extract(client, ds, log, staging_dir=None, rejouer=False):
    """Appelle /export pour le jour `ds` et sauvegarde le JSON brut en zone de staging.

    rejouer=True : relit staging/<ds>.json sans rappeler l'API (slide 15).
    """
    staging_dir = staging_dir or config.STAGING_DIR
    staging_dir.mkdir(parents=True, exist_ok=True)
    chemin = staging_dir / f"{ds}.json"

    if rejouer and chemin.exists():
        log.info("EXTRACT | rejeu depuis la zone de staging %s : aucun appel API", chemin.name)
        brut = json.loads(chemin.read_text(encoding="utf-8"))
    else:
        try:
            brut = client.export(ds, list(config.CHAMBRES))
        except requests.HTTPError as err:
            statut = err.response.status_code if err.response is not None else "?"
            nature = "client (4XX)" if str(statut).startswith("4") else "serveur (5XX)"
            log.error("EXTRACT | erreur HTTP %s côté %s : %s", statut, nature, err)
            raise
        except requests.ConnectionError as err:
            log.error("EXTRACT | la requête n'a pas atteint le serveur : %s", err)
            raise
        except requests.Timeout as err:
            log.error("EXTRACT | délai dépassé : %s", err)
            raise
        brut["results"] = [
            {k: v for k, v in d.items() if k not in CHAMPS_NON_CONSERVES}
            for d in brut.get("results", [])
        ]
        brut["_meta"] = {
            "date": ds,
            "mode": client.mode,
            "extrait_le": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        }
        chemin.write_text(json.dumps(brut, ensure_ascii=False, indent=1), encoding="utf-8")
        purger_staging(staging_dir, config.get_int("STAGING_RETENTION_JOURS", 30), log)

    total = int(brut.get("total", 0) or 0)
    extraites = len(brut.get("results", []))
    empreinte = sha256_fichier(chemin)
    log.info("EXTRACT | total annoncé par l'API=%s | extraites=%s | staging=%s | sha256=%s",
             total, extraites, chemin.name, empreinte)
    if extraites != total:
        log.warning("CONTRÔLE extract : %s décisions extraites pour %s annoncées par l'API",
                    extraites, total)
    return {"staging": str(chemin), "total_api": total, "extraites": extraites,
            "sha256_staging": empreinte}


# ============================================================= TRANSFORM
def normaliser_date(valeur):
    """Accepte AAAA-MM-JJ, l'ISO-8601 complet ou JJ/MM/AAAA ; renvoie AAAA-MM-JJ ou None."""
    if not valeur or not isinstance(valeur, str):
        return None
    valeur = valeur.strip()
    try:
        return datetime.fromisoformat(valeur.replace("Z", "+00:00")).date().isoformat()
    except ValueError:
        pass
    try:
        return datetime.strptime(valeur, "%d/%m/%Y").date().isoformat()
    except ValueError:
        return None


def aplatir(decision, ds):
    """Transforme une décision (JSON imbriqué) en ligne plate, avec .get() (TD2 4.2)."""
    publication = decision.get("publication") or []
    if isinstance(publication, str):
        publication = [publication]
    identifiant = decision.get("id")
    chambre = decision.get("chamber")
    return {
        "id": identifiant,
        "date_decision": normaliser_date(decision.get("decision_date")),
        "chambre": chambre,
        "chambre_libelle": config.CHAMBRES.get(chambre, chambre or ""),
        "numero": decision.get("number", ""),
        "ecli": decision.get("ecli", ""),
        "formation": decision.get("formation", ""),
        "solution": (decision.get("solution") or "").lower(),
        "publication": ",".join(publication),
        "bulletin": "b" in publication,
        "sommaire": (decision.get("summary") or "").strip(),
        "themes": " ; ".join(decision.get("themes") or []),
        # JSON imbriqué : la décision attaquée est un objet dans l'objet.
        "decision_attaquee": (decision.get("contested") or {}).get("title", ""),
        # Pas de lien pour les décisions fictives du mode mock : la page n'existerait pas.
        "url": (f"https://www.courdecassation.fr/decision/{identifiant}"
                if identifiant and not str(identifiant).startswith("mock-") else ""),
        "date_maj": decision.get("update_date", ""),
        "date_export": ds,
    }


def raison_rejet(ligne):
    if not ligne["id"]:
        return "id manquant"
    if ligne["date_decision"] is None:
        return "date de décision invalide"
    if ligne["chambre"] not in config.CHAMBRES:
        return f"chambre hors périmètre ({ligne['chambre']})"
    return None


def transform(staging, ds, run_id, log, quarantine_path=None):
    """Aplatit, normalise, déduplique et met en quarantaine les lignes invalides.

    Retourne (DataFrame propre, statistiques).
    """
    brut = json.loads(open(staging, encoding="utf-8").read())
    decisions = brut.get("results", [])
    log.debug("TRANSFORM | dimension avant filtre : %s décisions", len(decisions))

    lignes, quarantaine, vus, doublons_lot = [], [], set(), 0
    for position, decision in enumerate(decisions):
        ligne = aplatir(decision, ds)
        raison = raison_rejet(ligne)
        if raison:
            quarantaine.append({"position": position, "id": ligne["id"], "raison": raison})
            continue
        if ligne["id"] in vus:  # déduplication dans le lot (slide 16)
            doublons_lot += 1
            continue
        vus.add(ligne["id"])
        lignes.append(ligne)

    df = pd.DataFrame(lignes, columns=COLONNES)
    ecrire_quarantaine(quarantaine, run_id, quarantine_path)

    log.info("TRANSFORM | colonnes conservées : %s (texte intégral écarté)", len(COLONNES))
    log.info("TRANSFORM | valides=%s | quarantaine=%s | doublons dans le lot=%s",
             len(df), len(quarantaine), doublons_lot)
    for entree in quarantaine:
        log.warning("QUARANTAINE | position=%s | id=%s | %s",
                    entree["position"], entree["id"], entree["raison"])
    log.debug("TRANSFORM | dimension après filtre : %s", df.shape)

    stats = {"valides": len(df), "quarantaine": len(quarantaine), "doublons_lot": doublons_lot}
    return df, stats


def sauver_propre(df, staging, ds):
    """Écrit le résultat du transform pour la tâche load (tâches Airflow séparées)."""
    chemin = staging.parent / f"{ds}_propre.json"
    df.to_json(chemin, orient="records", force_ascii=False, indent=1)
    return str(chemin)


def lire_propre(chemin):
    df = pd.read_json(chemin, orient="records", dtype=False, convert_dates=False)
    if df.empty:
        return pd.DataFrame(columns=COLONNES)
    return df[COLONNES]


# ================================================================== LOAD
DDL_DECISIONS = """
CREATE TABLE IF NOT EXISTS decisions (
    id                TEXT PRIMARY KEY,
    date_decision     TEXT NOT NULL,
    chambre           TEXT NOT NULL CHECK (chambre IN ('civ1', 'civ2')),
    chambre_libelle   TEXT,
    numero            TEXT,
    ecli              TEXT,
    formation         TEXT,
    solution          TEXT,
    publication       TEXT,
    bulletin          INTEGER NOT NULL DEFAULT 0 CHECK (bulletin IN (0, 1)),
    sommaire          TEXT,
    themes            TEXT,
    decision_attaquee TEXT,
    url               TEXT,
    date_maj          TEXT,
    date_export       TEXT NOT NULL,
    run_id            TEXT,
    charge_le         TEXT NOT NULL
)
"""

_COLS_LOAD = COLONNES + ["run_id", "charge_le"]
# Requête paramétrée : seules des constantes (noms de colonnes) sont concaténées,
# toutes les valeurs passent par des paramètres liés (slide 48).
UPSERT_DECISIONS = (
    f"INSERT INTO decisions ({', '.join(_COLS_LOAD)}) "
    f"VALUES ({', '.join(':' + c for c in _COLS_LOAD)}) "
    "ON CONFLICT(id) DO UPDATE SET "
    + ", ".join(f"{c} = excluded.{c}" for c in _COLS_LOAD if c != "id")
)


def creer_tables(conn):
    conn.execute(text(DDL_DECISIONS))


def load(df, engine, run_id, log, extraites=None):
    """Upsert idempotent : relancer le même jour ne crée aucun doublon (slide 39).

    Toute l'écriture se fait dans une transaction (ACID, slide 5) : elle aboutit
    entièrement ou pas du tout.
    """
    charge_le = datetime.now(timezone.utc).isoformat(timespec="seconds")
    ids = df["id"].tolist()

    with engine.begin() as conn:
        creer_tables(conn)
        avant = conn.execute(text("SELECT COUNT(*) FROM decisions")).scalar_one()
        existants = set()
        if ids:
            requete = text("SELECT id FROM decisions WHERE id IN :ids").bindparams(
                bindparam("ids", expanding=True))
            existants = {r[0] for r in conn.execute(requete, {"ids": ids})}
            a_ecrire = df.assign(run_id=run_id, charge_le=charge_le,
                                 bulletin=df["bulletin"].astype(bool).astype(int))
            a_ecrire = a_ecrire.astype(object).where(a_ecrire.notna(), None)
            conn.execute(text(UPSERT_DECISIONS), a_ecrire.to_dict("records"))
        apres = conn.execute(text("SELECT COUNT(*) FROM decisions")).scalar_one()

        inserees = len(ids) - len(existants)
        # Contrôle de rapprochement : la base doit avoir grossi exactement des nouvelles lignes.
        if apres - avant != inserees:
            raise ControleEchoue(
                f"Base passée de {avant} à {apres} lignes alors que {inserees} insertions étaient attendues")

    stats = {"avant": avant, "apres": apres, "inserees": inserees,
             "doublons_evites": len(existants)}
    log.info("BILAN | run_id=%s | extraites=%s | insérées=%s | doublons évités=%s | lignes en base %s -> %s",
             run_id, extraites if extraites is not None else len(ids),
             inserees, len(existants), avant, apres)
    return stats


def controle_rapprochement(ext, tra, loa, log):
    """Rapprochement source / cible (slide 39) : aucune ligne ne doit disparaître en silence.

    extraites = chargées (insérées + déjà présentes) + quarantaine + doublons du lot
    """
    chargees = loa["inserees"] + loa["doublons_evites"]
    ecart = ext["extraites"] - (chargees + tra["quarantaine"] + tra["doublons_lot"])
    log.info("CONTRÔLE | annoncées=%s | extraites=%s | chargées=%s | quarantaine=%s | doublons lot=%s",
             ext["total_api"], ext["extraites"], chargees, tra["quarantaine"], tra["doublons_lot"])
    if ecart != 0:
        log.error("CONTRÔLE | %s ligne(s) perdue(s) entre l'extraction et le chargement", ecart)
        raise ControleEchoue(f"{ecart} ligne(s) perdue(s) entre extract et load")
    if ext["total_api"] and chargees == 0:
        log.warning("CONTRÔLE | l'API annonçait %s décisions mais aucune n'a été chargée",
                    ext["total_api"])


def load_naif(df, engine, table="decisions_naif"):
    """Version NAÏVE (à ne pas faire) : to_sql(if_exists='append') sans clé.

    Sert uniquement à reproduire le cas « Ventes doubles » du cours.
    """
    df.to_sql(table, engine, if_exists="append", index=False)
    with engine.connect() as conn:
        return conn.execute(text(f"SELECT COUNT(*) FROM {table}")).scalar_one()


def date_iso(ds):
    """Valide le format AAAA-MM-JJ d'une date passée en argument."""
    return date.fromisoformat(ds).isoformat()
