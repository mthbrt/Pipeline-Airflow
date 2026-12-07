"""Accès à l'API Judilibre et tâche check_api (risque 2 : panne de l'API)."""
import os
import time

import requests
from requests.exceptions import ConnectionError, HTTPError, Timeout

from utils.base import creer_tables, executer_sql
from utils.config import MODE, NB_ESSAIS, URL_API, URL_JETON
from utils.journal import log, maintenant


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


def check_api(ds):
    """Tâche de branchement, cas « Météo capricieuse ».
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
