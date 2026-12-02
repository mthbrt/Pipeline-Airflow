# Veille jurisprudentielle quotidienne – Projet UE12

**Qualité, Intégrité et disponibilité des données** – ENSAR 2

Chaque matin à 7 h, la direction juridique d'un assureur reçoit un fichier Excel avec les décisions
rendues la veille par la Cour de cassation, limitées aux deux chambres qui la concernent :

- **2e chambre civile** : assurance, accidents de la circulation ;
- **1re chambre civile** : contrats.

Les données viennent de l'API publique **Judilibre** (plateforme PISTE, authentification OAuth2).

Le pipeline traite deux risques du cours, et une partie sécurité traite un troisième :

| Risque | Cas du cours | Axe |
|---|---|---|
| 1. Perte / Duplication | « Ventes doubles », « Zéro vente hier » | Intégrité |
| 2. Retards / Pannes | « Météo capricieuse » | Disponibilité |
| Fuite de données | slides 47-48 | Sécurité / Confidentialité |

---

## 1. Architecture

```
                 ┌─► extract ─► transform ─► load ─► build_excel ─► send_mail (Excel en pièce jointe)
check_api ───────┤
(Branch)         └─► alerte_api_down ─► send_mail_degrade (dernier Excel valide + « données non à jour »)

default_args : retries, retry_delay, retry_exponential_backoff, email_on_failure, on_failure_callback
```

| Tâche | Ce qu'elle fait | Lien avec le cours |
|---|---|---|
| `check_api` (BranchPythonOperator) | Appelle `/healthcheck`. Si l'API répond, lance l'ETL. Sinon, Airflow réessaie avec un délai croissant ; à la dernière tentative, bascule en mode dégradé au lieu d'échouer. | Branching (TD3 3.7) ; « le pipeline fonctionne quand même » (cas Météo capricieuse) |
| `extract` | Jeton OAuth2, puis `/export` pour le jour `{{ ds }}` (par lots de 1000), avec `timeout` et `raise_for_status()` dans un `try/except`. Le JSON brut est sauvegardé dans `staging/AAAA-MM-JJ.json`, et son empreinte SHA-256 est journalisée. | Extraction incrémentale et zone de staging (slide 15) ; gestion des erreurs (TD1 partie 6) |
| `transform` | Aplatit le JSON imbriqué avec `.get()`, normalise les dates (AAAA-MM-JJ, ISO, JJ/MM/AAAA), garde 16 colonnes utiles, déduplique le lot et met les lignes invalides en quarantaine (`logs/quarantine.log`). | JSON imbriqués (TD2 4.2) ; fiabiliser, minimiser (slide 16) ; quarantaine (slide 41) |
| `load` | Upsert dans SQLite (`id` en clé primaire, `INSERT … ON CONFLICT DO UPDATE`) via des requêtes paramétrées, dans une transaction. Contraintes `CHECK` sur la chambre et `NOT NULL` sur la date. | Idempotence (slide 39) ; contraintes et transactions ACID (slide 5) |
| Contrôles | Après chaque étape : comptages journalisés et rapprochement `extraites = chargées + quarantaine + doublons`. Si une ligne disparaît, le run s'arrête. | « Contrôles après chaque étape » (slide 39) |
| `build_excel` | Excel de 3 onglets ; empreinte SHA-256 du fichier dans les logs et dans le mail. | `to_excel` (TD2) ; empreintes (slide 5) |
| `send_mail` | `EmailOperator` avec le fichier en pièce jointe (`files=`), via le SMTP du compte SEL. | TD3 3.4.3 |
| `alerte_api_down` | Reprend le dernier Excel valide, ajoute un bandeau rouge « DONNÉES NON À JOUR » et un rapport du run au statut DÉGRADÉ. | Disponibilité, mode dégradé (slide 56) |

Chaque run est aussi tracé dans la table `pipeline_runs` (statut, durée, retries, comptages). On peut
ainsi retrouver après coup les jours où le traitement n'est pas passé (slide 43).

## 2. Le livrable : un Excel de 3 onglets

| Onglet | Pour qui | Contenu |
|---|---|---|
| **Synthèse** | Juristes | KPI 1 : décisions du jour par chambre. KPI 2 : décisions à lire en priorité (publiées au Bulletin), listées sous le tableau. KPI 3 : taux de cassation sur 30 jours = cassations ÷ (cassations + rejets). |
| **Décisions du jour** | Juristes | Le détail (chambre, n° de pourvoi, solution, sommaire, thèmes, décision attaquée, ECLI, lien). Les décisions du Bulletin sont en tête, avec un filtre automatique. |
| **Rapport du run** | Fiabilité | KPI 4, complétude : chargées / annoncées par l'API, avec la quarantaine, les doublons du lot et les doublons évités. KPI 5, statut du run : OK / DÉGRADÉ / KO, durée, nombre de retries. Historique des derniers runs. |

## 3. Installation

Prérequis : Python 3.12 et `uv` (`pip install uv`), comme au TD3.

```bash
cd Projet
uv venv --python 3.12 .venv
source .venv/bin/activate
uv pip install -r requirements.txt      # contraintes Airflow 3.3.2 / Python 3.12 en 1re ligne
cp .env.example .env                    # MODE=mock par défaut : aucun compte nécessaire
```

> Si votre Python n'est pas en 3.12, adaptez le second `constraints-` dans la 1re ligne de
> `requirements.txt` (par exemple `constraints-3.11.txt`), comme au TD3.

### Lancer Airflow

```bash
./lancer_airflow.sh            # = airflow standalone, UI sur http://localhost:8080
```

Le script charge le `.env`, pointe `dags_folder` vers `Projet/dags`, désactive les exemples et
configure le SMTP par variables d'environnement. Aucun mot de passe n'est écrit dans `airflow.cfg`.
La base Airflow est créée dans `~/airflow_veille_juri`, hors de OneDrive et séparée de celle du TD3.
Identifiant : `admin` ; mot de passe : `cat ~/airflow_veille_juri/simple_auth_manager_passwords.json.generated`.

Toute commande Airflow passe par le même script :
`./lancer_airflow.sh dags test veille_juri 2026-12-08`.

### Mode mock ou vraie API

| `MODE` | Source | Usage |
|---|---|---|
| `mock` (défaut) | `mock/export_AAAA-MM-JJ.json` | Rejouer tous les scénarios sans compte PISTE (données fictives) |
| `piste` | API Judilibre | Renseigner `PISTE_CLIENT_ID` / `PISTE_CLIENT_SECRET` dans `.env` (bac à sable par défaut ; URLs de production en commentaire) |

Les fichiers mock vont du 09/11 au 10/12/2026 (jours ouvrés). Ils sont **fictifs** : identifiants
`mock-…`, ECLI contenant `MOCK`. On les régénère avec `python mock/generer_mocks.py`.

Avant la démo, amorcez 30 jours d'historique pour que le taux de cassation ait du sens :

```bash
python scripts/run_local.py --debut 2026-11-09 --fin 2026-12-07
```

## 4. Scénarios de démonstration

| # | Scénario | Commande | Résultat attendu |
|---|---|---|---|
| 1 | Run nominal | `./lancer_airflow.sh dags test veille_juri 2026-12-08` | 17 annoncées → 14 chargées, 2 en quarantaine (date invalide, chambre sociale), 1 doublon du lot. Excel dans `output/`, mail dans `output/mails/` (ou envoyé si `ENVOI_MAIL=true`). |
| 2a | **Risque 1** : relance du même jour | relancer la même commande | Log `BILAN \| … \| insérées=0 \| doublons évités=14 \| lignes en base N -> N`. La base ne bouge pas. |
| 2b | **Risque 1** : ce qu'on évite | `python scripts/demo_ventes_doubles.py` | Load idempotent : 14 puis 14 lignes. `to_sql(if_exists="append")` naïf : 14 puis **28** lignes, comme dans le cas « Ventes doubles ». |
| 2c | Rejouer sans rappeler l'API | `./lancer_airflow.sh dags test veille_juri 2026-12-08 -c '{"rejouer_staging": true}'` | Log `EXTRACT \| rejeu depuis la zone de staging … : aucun appel API`. |
| 3 | **Risque 2** : API en panne | Variable Airflow `SIMULER_PANNE=true` (Admin > Variables), ou `SIMULER_PANNE=true` dans `.env`. En `MODE=piste`, une fausse `JUDILIBRE_BASE_URL` ou une coupure Wi-Fi fait pareil. Puis lancer le 2026-12-09. | Dans l'UI, `check_api` passe en *up_for_retry* 3 fois (délai croissant), puis la branche `alerte_api_down` s'exécute. Le mail part quand même, avec l'Excel du 08/12, un bandeau « DONNÉES NON À JOUR » et le statut DÉGRADÉ avec 3 retries. |
| 4 | Complétude < 100 % | lancer le 2026-12-10 | L'API annonce 12 décisions et n'en renvoie que 9 : warning `CONTRÔLE extract`, complétude à 75 % dans le Rapport du run. |
| 5 | Échec franc | `echo "{" > mock/export_2026-12-11.json` (réponse corrompue), puis lancer le 2026-12-11. Supprimer le fichier ensuite. | `extract` échoue après 3 retries espacés : `email_on_failure` (si mails actifs), log `RUN KO \| Échec de extract : JSONDecodeError…`, statut **KO** dans `pipeline_runs` et dans l'historique de l'Excel suivant. |
| 6 | **Fuite** : secret commité | `git init && pre-commit install`, puis `bash scripts/demo_fuite_secret.sh` | `Commit REFUSÉ par gitleaks` (règle `piste-client-secret`). |

Pour accélérer la démo de panne, mettez `RETRY_DELAY_CHECK_SECONDS=2` dans `.env`
(10 s par défaut, puis 20 s et 40 s).

## 5. Sécurité (slide 48)

- **Secrets hors du code** : `client_id`, `client_secret` et mot de passe SEL sont dans le `.env`
  (ignoré par Git) ou dans les Variables / Connections Airflow. Le dépôt ne contient que `.env.example`.
- **Scan des dépôts** : gitleaks en pre-commit (`.pre-commit-config.yaml`), avec les règles par défaut
  et deux règles dédiées (`.gitleaks.toml`) : secret PISTE et mot de passe SMTP.
- **Logs propres** : le jeton OAuth2 n'est jamais journalisé (seulement sa durée de validité). Un filtre
  masque tout motif `Bearer …`, `client_secret=…` ou `password=…`. La quarantaine ne journalise que l'id
  et la raison du rejet.
- **Requêtes SQL paramétrées** : toutes les valeurs passent par des paramètres liés.
- **Minimisation** : le texte intégral (`text`, `zones`) est retiré dès l'extraction. On garde le
  sommaire, la solution et les métadonnées. Le staging est purgé après 30 jours (`STAGING_RETENTION_JOURS`).
- **Intégrité** : empreinte SHA-256 du staging et de l'Excel envoyé.

## 6. Tests

```bash
pytest
```

16 tests, dont :

- unitaires sur `transform` (DataFrame, colonnes minimisées, quarantaine, normalisation des dates,
  JSON imbriqué) ;
- idempotence du `load`, duplication du load naïf, contrainte `CHECK`, contrôle de rapprochement ;
- bout en bout : jeu `no_data.json` comparé à un DataFrame vide avec `df.equals()`, données relues en
  base égales aux données transformées, Excel de 3 onglets, mode dégradé.

## 7. Arborescence

```
Projet/
├── dags/veille_juri_dag.py      DAG Airflow
├── veille_juri/                 code métier (testable sans Airflow)
│   ├── config.py                paramètres (.env / Variables Airflow)
│   ├── api.py                   client Judilibre : OAuth2, timeout, pagination, mode mock
│   ├── etl.py                   extract / transform / load / contrôles
│   ├── rapport.py               KPI, Excel, mails
│   ├── runs.py                  journal des runs (pipeline_runs)
│   ├── taches.py                fonctions appelées par les opérateurs
│   └── logs.py                  logs horodatés, masquage des secrets, quarantaine
├── mock/                        réponses API simulées (fictives) + générateur
├── scripts/                     run_local.py, demo_ventes_doubles.py, demo_fuite_secret.sh
├── tests/                       pytest
├── lancer_airflow.sh
├── requirements.txt  .env.example  .gitignore  .gitleaks.toml  .pre-commit-config.yaml
└── (créés à l'exécution) staging/  output/  logs/  data_warehouse.sqlite
```

## 8. Limites connues

- Judilibre publie les arrêts avec quelques jours de décalage. En `MODE=piste`, l'export de la veille
  peut être vide alors que des décisions ont été rendues. Pour une vraie veille, il faudrait filtrer
  sur `date_type=update` ou balayer les 7 derniers jours ; l'upsert rend cette relecture sans risque.
- Le bac à sable PISTE contient un jeu de données figé : utilisez les URLs de production pour des
  décisions réelles.
- L'envoi SMTP n'a pas été testé sans compte SEL. Le DAG bascule sur l'`EmailOperator` dès que
  `ENVOI_MAIL=true` et qu'un destinataire est renseigné.
