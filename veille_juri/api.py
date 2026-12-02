"""Client de l'API Judilibre (PISTE), repris du TD1 partie 7.1 (api_piste.py).

- Authentification OAuth2 « client credentials » (TD1 partie 5 et 7.1).
- timeout sur chaque requête et raise_for_status() (TD1 partie 6).
- Pagination de /export par lots de 1000 (maximum autorisé par l'API).
- MODE=mock : lit les réponses enregistrées dans mock/ pour rejouer
  les scénarios sans compte PISTE.
"""
import json
import logging

import requests

from . import config


class ApiIndisponible(Exception):
    """L'API ne répond pas ou refuse la requête."""


class JudilibreClient:
    def __init__(self, mode="mock", base_url=config.SANDBOX_BASE_URL,
                 token_url=config.SANDBOX_TOKEN_URL, client_id=None, client_secret=None,
                 timeout=30, simuler_panne=False, mock_dir=None, logger=None):
        self.mode = mode
        self.base_url = base_url.rstrip("/")
        self.token_url = token_url
        self._client_id = client_id
        self._client_secret = client_secret
        self.timeout = (5, timeout)  # (connexion, lecture) en secondes
        self.simuler_panne = simuler_panne
        self.mock_dir = mock_dir or config.MOCK_DIR
        self.log = logger or logging.getLogger("veille_juri")
        self._jeton = None

    @classmethod
    def depuis_config(cls, logger=None):
        return cls(
            mode=config.get_setting("MODE", "mock").lower(),
            base_url=config.get_setting("JUDILIBRE_BASE_URL", config.SANDBOX_BASE_URL),
            token_url=config.get_setting("PISTE_TOKEN_URL", config.SANDBOX_TOKEN_URL),
            client_id=config.get_setting("PISTE_CLIENT_ID"),
            client_secret=config.get_setting("PISTE_CLIENT_SECRET"),
            timeout=config.get_int("HTTP_TIMEOUT_SECONDS", 30),
            simuler_panne=config.get_bool("SIMULER_PANNE"),
            logger=logger,
        )

    # ------------------------------------------------------------------ OAuth2
    def _obtenir_jeton(self):
        if self._jeton:
            return self._jeton
        if not (self._client_id and self._client_secret):
            raise ApiIndisponible(
                "Identifiants PISTE absents : renseigner PISTE_CLIENT_ID et "
                "PISTE_CLIENT_SECRET (.env ou Variables Airflow), ou passer en MODE=mock."
            )
        reponse = requests.post(
            self.token_url,
            data={
                "grant_type": "client_credentials",
                "client_id": self._client_id,
                "client_secret": self._client_secret,
                "scope": "openid",
            },
            timeout=self.timeout,
        )
        reponse.raise_for_status()
        corps = reponse.json()
        self._jeton = corps["access_token"]
        # On journalise la durée de validité, jamais le jeton lui-même.
        self.log.info("Jeton OAuth2 obtenu (valide %s s)", corps.get("expires_in", "?"))
        return self._jeton

    def _get(self, chemin, params=None):
        reponse = requests.get(
            f"{self.base_url}{chemin}",
            params=params,
            headers={
                "Authorization": f"Bearer {self._obtenir_jeton()}",
                "Accept": "application/json",
            },
            timeout=self.timeout,
        )
        reponse.raise_for_status()
        return reponse.json()

    def _lire_mock(self, nom):
        chemin = self.mock_dir / nom
        if not chemin.exists():
            return None
        return json.loads(chemin.read_text(encoding="utf-8"))

    # --------------------------------------------------------------- Endpoints
    def healthcheck(self):
        """True si l'API répond « disponible », False sinon (jamais d'exception)."""
        if self.simuler_panne:
            self.log.warning("SIMULER_PANNE=true : l'API est considérée comme indisponible")
            return False
        if self.mode == "mock":
            corps = self._lire_mock("healthcheck.json") or {}
            return corps.get("status") == "disponible"
        try:
            corps = self._get("/healthcheck")
        except (requests.RequestException, ApiIndisponible, ValueError) as err:
            self.log.warning("Healthcheck KO : %s: %s", type(err).__name__, str(err)[:300])
            return False
        return corps.get("status") == "disponible"

    def export(self, date, chambres):
        """Décisions de la Cour de cassation rendues à `date` pour les chambres demandées.

        Retourne {"total": <annoncé par l'API>, "results": [...]}.
        """
        if self.simuler_panne:
            raise ApiIndisponible("Panne simulée (SIMULER_PANNE=true)")
        if self.mode == "mock":
            corps = self._lire_mock(f"export_{date}.json")
            if corps is None:  # pas d'audience ce jour-là
                return {"total": 0, "results": []}
            return {"total": corps.get("total", 0), "results": corps.get("results", [])}

        resultats, lot, total = [], 0, 0
        while True:
            corps = self._get("/export", params={
                "jurisdiction": "cc",
                "chamber": list(chambres),
                "date_start": date,
                "date_end": date,
                "date_type": "creation",
                "batch_size": 1000,
                "batch": lot,
            })
            total = corps.get("total", 0)
            resultats.extend(corps.get("results", []))
            self.log.debug("Lot %s reçu : %s décisions cumulées sur %s", lot, len(resultats), total)
            if not corps.get("next_batch") or len(resultats) >= total:
                break
            lot += 1
        return {"total": total, "results": resultats}
