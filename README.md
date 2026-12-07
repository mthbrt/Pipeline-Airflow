# Pipeline-Airflow : veille jurisprudentielle quotidienne

Mini-projet de l'UE12 « Qualité, intégrité et disponibilité des données ».

Chaque matin, un DAG Airflow récupère les décisions de la veille de la Cour de cassation sur
l'API Judilibre, les contrôle, les range dans une base SQLite et envoie un Excel aux juristes.
Si l'API est en panne, il envoie le dernier Excel valide avec la mention « DONNÉES NON À JOUR ».

## Sommaire

1. [Le besoin](#1-le-besoin)
2. [Vue d'ensemble](#2-vue-densemble)
3. [Organisation du code](#3-organisation-du-code)
4. [Le pipeline, étape par étape](#4-le-pipeline-étape-par-étape)
5. [Qualité des données](#5-qualité-des-données)
6. [Risques traités](#6-risques-traités)
7. [Traçabilité et indicateurs](#7-traçabilité-et-indicateurs)
8. [Sécurité](#8-sécurité)
9. [Installation](#9-installation)
10. [Configuration](#10-configuration)
11. [Utilisation](#11-utilisation)
12. [Scénarios de démonstration](#12-scénarios-de-démonstration)
13. [Tests](#13-tests)
14. [Dépannage](#14-dépannage)
15. [Limites](#15-limites)

---

## 1. Le besoin

La direction juridique d'un assureur veut recevoir chaque matin un Excel avec les décisions
rendues la veille par la Cour de cassation, pour deux chambres :

- la **1re chambre civile** (`civ1`) : contrats, responsabilité ;
- la **2e chambre civile** (`civ2`) : assurance, accidents.

Les données viennent de l'**API Judilibre**, publiée par la Cour de cassation sur le portail
**PISTE** de l'État, avec une authentification OAuth2.

## 2. Vue d'ensemble

```
                ┌─► extract ─► transform ─► load ─► build_excel ─► send_mail
    check_api ──┤
    (branche)   └─► alerte_api_down ─► send_mail_degrade
```

- **Planning** : tous les jours à 7 h (heure de Paris). Avec `CronDataIntervalTimetable`, la date
  traitée `{{ ds }}` est celle de la veille : le run du 9 à 7 h traite les décisions du 8.
- **Branchement** : `check_api` choisit la branche normale si l'API répond, la branche dégradée sinon.
- **Communication entre tâches** : les tâches ne se passent pas de variables. Elles échangent
  par des fichiers (`staging/`) et par la base SQLite (`data_warehouse.sqlite`).
- **Deux modes** : `MODE=mock` rejoue des réponses d'API enregistrées dans `data/` (décisions
  fictives, avec des erreurs glissées exprès) ; `MODE=piste` interroge la vraie API.

## 3. Organisation du code

Une tâche du DAG = une fonction, rangée dans le fichier de son étape.

| Fichier | Contenu | Tâches du DAG |
|---|---|---|
| [`veille_juri_dag.py`](veille_juri_dag.py) | Le DAG : tâches, ordre, planning, relances, mails | — |
| [`utils/config.py`](utils/config.py) | Paramètres : dossiers, mode, adresses de l'API, chambres suivies | — |
| [`utils/journal.py`](utils/journal.py) | Logs (`pipeline.log`, `quarantine.log`), horodatage, empreintes SHA-256 | — |
| [`utils/base.py`](utils/base.py) | Base SQLite : tables `decisions` et `runs`, requêtes paramétrées | — |
| [`utils/api.py`](utils/api.py) | Appel à l'API (OAuth2), test de disponibilité, essais répétés | `check_api` |
| [`utils/extraction.py`](utils/extraction.py) | E de ETL : extraction du jour, copie brute dans `staging/` | `extract` |
| [`utils/transformation.py`](utils/transformation.py) | T de ETL : aplatissement du JSON, dates, quarantaine, doublons du lot | `transform` |
| [`utils/chargement.py`](utils/chargement.py) | L de ETL : chargement idempotent, bilan, rapprochement | `load` |
| [`utils/rapport_excel.py`](utils/rapport_excel.py) | L'Excel de 3 onglets et ses 5 KPI | `build_excel` |
| [`utils/alertes.py`](utils/alertes.py) | Branche dégradée, mail simulé, statut KO en cas d'échec | `alerte_api_down`, mails |
| [`tests/test_etl.py`](tests/test_etl.py) | 6 tests pytest | — |
| [`demo_ventes_doubles.py`](demo_ventes_doubles.py) | Démonstration du risque de doublons | — |

Fichiers de configuration : `.env.example` (modèle du `.env`), `requirements.txt`,
`.pre-commit-config.yaml` (gitleaks), `.airflowignore` (dossiers qu'Airflow ne doit pas lire
comme des DAG), `pytest.ini`.

Dossiers produits par les runs (ignorés par Git, recréés automatiquement) :

| Dossier ou fichier | Contenu |
|---|---|
| `staging/` | `{date}.json` (réponse brute de l'API) et `{date}_propre.csv` (après nettoyage) |
| `data_warehouse.sqlite` | La base : décisions chargées et historique des runs |
| `output/` | Un Excel par jour, et `derniere_veille.xlsx` (le dernier Excel valide) |
| `logs/` | `pipeline.log` (déroulé de chaque run) et `quarantine.log` (lignes rejetées) |

## 4. Le pipeline, étape par étape

### `check_api` : l'API répond-elle ?
- Crée la ligne du jour dans la table `runs`, avec le statut `EN COURS`.
- Teste l'API jusqu'à **4 fois**, en attendant 10 s, puis 20 s, puis 40 s entre deux essais.
- Si l'API répond : branche normale (`extract`). Sinon : branche dégradée (`alerte_api_down`).
  Le pipeline ne plante pas.

### `extract` : récupérer les décisions du jour
- Demande un jeton OAuth2 à PISTE, puis appelle `/export` pour **un seul jour** (extraction
  incrémentale), sur les chambres `civ1` et `civ2`.
- Retire le texte intégral des décisions (minimisation).
- Écrit la réponse brute dans `staging/{date}.json` et journalise son empreinte SHA-256.
- **Contrôle** : compare le nombre de décisions annoncé par l'API au nombre reçu.

### `transform` : nettoyer
- Relit la copie de `staging/` : l'étape peut être rejouée sans rappeler l'API.
- Aplatit le JSON imbriqué en tableau pandas, avec `.get()` (pas de plantage si un champ manque).
- Met les dates au format `AAAA-MM-JJ` et applique les règles de qualité (section 5).
- Écrit `staging/{date}_propre.csv`.

### `load` : charger en base sans doublon
- Lit les identifiants déjà en base et n'insère **que les nouveaux**, dans une transaction.
- Écrit une ligne `BILAN` : extraites, insérées, doublons évités, lignes en base avant et après.
- Rapproche la source et la cible : le nombre de décisions du jour en base doit être égal au
  nombre à charger.

### `build_excel` : produire le livrable
Un Excel de 3 onglets (section 7), copié aussi dans `output/derniere_veille.xlsx`.

### `send_mail` : envoyer aux juristes
`EmailOperator` avec l'Excel en pièce jointe. Avec `ENVOI_MAIL=0`, le mail n'est pas envoyé :
la tâche écrit seulement une ligne `MAIL NON ENVOYÉ` dans `logs/pipeline.log`.

### Branche dégradée : `alerte_api_down` puis `send_mail_degrade`
Le run passe au statut `DÉGRADÉ`, puis le dernier Excel valide est envoyé avec l'objet
« DONNÉES NON À JOUR ».

### En cas de plantage d'une tâche
Airflow relance la tâche 2 fois (`retries=2`, 10 s d'écart). Si elle échoue encore, Airflow envoie
un mail d'alerte (`email_on_failure`, si `ENVOI_MAIL=1`) et le run passe au statut `KO`.

`retries` traite les **plantages** (un bug, un disque plein). La **panne de l'API** est traitée à
part, par les essais de `check_api` et la branche dégradée.

## 5. Qualité des données

| Problème | Ce que fait le pipeline | Où |
|---|---|---|
| Champ absent dans le JSON | `.get()` avec une valeur par défaut | `transformation.aplatir` |
| Dates en plusieurs formats | `JJ/MM/AAAA` converti en `AAAA-MM-JJ` | `transformation.normaliser_date` |
| Identifiant manquant, date invalide, chambre hors périmètre | Ligne mise en **quarantaine** et notée dans `logs/quarantine.log` (identifiant et raison), au lieu d'être supprimée en silence | `transformation.raison_rejet` |
| Même décision deux fois dans la réponse | `drop_duplicates("id")`, compteur « doublons du lot » | `transformation.transform` |
| Décisions perdues entre l'API et nous | Contrôle « annoncées / reçues » et KPI de complétude | `extraction.extract` |
| Relance d'un jour déjà chargé | Chargement idempotent (section 6) | `chargement.load` |
| Valeur interdite en base | Contraintes SQL : clé primaire sur `id`, `CHECK` sur la chambre et le statut | `base.py` |

## 6. Risques traités

### Risque 1 : doublons et perte de données
- **Le risque** : Airflow rejoue un run (relance, erreur humaine) et les décisions sont insérées
  deux fois ; ou des décisions se perdent sans que personne ne le voie.
- **La parade** :
  - `load` n'insère que les identifiants absents de la base, dans une transaction (tout ou rien) ;
  - l'identifiant est la clé primaire : même avec un bug, la base refuse un doublon ;
  - chaque écart est expliqué : quarantaine, doublons du lot, contrôle « annoncées / reçues ».
- **Où** : [`utils/chargement.py`](utils/chargement.py), [`utils/transformation.py`](utils/transformation.py).
- **Le reproduire** : scénarios 2, 3 et 6 (section 12).

### Risque 2 : panne ou lenteur de l'API
- **Le risque** : l'API Judilibre ne répond pas (les CGU la présentent comme une version bêta,
  sans niveau de disponibilité garanti).
- **La parade** :
  - 4 essais avec des attentes croissantes (10, 20, 40 s), pour laisser l'API se rétablir sans
    la saturer ni dépasser les quotas de PISTE ;
  - puis branche dégradée : les juristes reçoivent le dernier Excel valide avec un avertissement ;
  - statut `DÉGRADÉ` dans la table `runs`.
- **Où** : [`utils/api.py`](utils/api.py), [`utils/alertes.py`](utils/alertes.py).
- **Le reproduire** : scénario 5.

### Fuite de données
- **Le risque** : un identifiant PISTE ou un mot de passe publié sur GitHub ou écrit dans un log.
- **La parade** : section 8. En cas de fuite avérée : réinitialiser les identifiants sur PISTE,
  prévenir la Cour de cassation ou l'AIFE (prévu par les CGU de Judilibre), purger l'historique Git.
- **Le reproduire** : scénario 7.

## 7. Traçabilité et indicateurs

- **`logs/pipeline.log`** : une ligne par étape, facile à filtrer avec `grep` :
  `CHECK_API`, `EXTRACT`, `TRANSFORM`, `BILAN`, `CONTRÔLE` (écart détecté), `EXCEL`, `MAIL`.
- **`logs/quarantine.log`** : les lignes rejetées, avec leur identifiant et la raison.
- **Table `runs`** : une ligne par jour traité (statut, essais, compteurs, début et fin).
  Statuts possibles : `EN COURS`, `OK`, `DÉGRADÉ`, `KO`.

L'Excel envoyé :

| Onglet | Contenu |
|---|---|
| **Synthèse** | KPI 1 : décisions du jour par chambre. KPI 2 : décisions à lire en priorité (publiées au Bulletin). KPI 3 : taux de cassation sur 30 jours = cassations ÷ (cassations + rejets) |
| **Décisions du jour** | Une ligne par décision (date, chambre, numéro, solution, sommaire, thèmes, décision attaquée, lien). Celles publiées au Bulletin sont en premier et surlignées en jaune |
| **Rapport du run** | KPI 4 : complétude = chargées ÷ annoncées par l'API. KPI 5 : statut, essais d'appel à l'API, durée. Historique des 10 derniers runs |

Comme l'exigent les CGU de Judilibre, la Synthèse et l'onglet des décisions citent la source,
« base Open Data de la Cour de cassation (API Judilibre) », et la Synthèse donne la date d'extraction.

Une complétude inférieure à 100 % n'est pas forcément une perte : les décisions en quarantaine
et les doublons du lot sont annoncés par l'API mais volontairement non chargés.

## 8. Sécurité

- **Secrets hors du code** : identifiants PISTE et mot de passe mail dans le `.env`, listé dans
  le `.gitignore`. Le dépôt ne contient que le modèle `.env.example`, sans valeurs.
- **gitleaks** en pre-commit : un commit qui contient un secret est refusé.
- **Logs propres** : le jeton OAuth2 n'est jamais journalisé ; la quarantaine ne note que
  l'identifiant et la raison du rejet.
- **Requêtes SQL paramétrées** (`:nom`), jamais de valeur collée dans le texte SQL.
- **Minimisation** : le texte intégral des décisions n'est pas conservé.
- **Intégrité** : empreinte SHA-256 de chaque copie de staging et de chaque Excel, dans les logs.

## 9. Installation

Prérequis : Python 3.12, macOS ou Linux (sous Windows, utiliser WSL), Git.

```bash
git clone https://github.com/mthbrt/Pipeline-Airflow.git
cd Pipeline-Airflow
pip install uv
uv venv --python 3.12 .venv
source .venv/bin/activate
uv pip install -r requirements.txt
cp .env.example .env
source .env
airflow db migrate
```

`airflow db migrate` crée la base interne d'Airflow (une seule fois). En `MODE=mock` (par
défaut), aucun compte n'est nécessaire : le projet fonctionne dès cette étape.

## 10. Configuration

Le `.env` contient les réglages et les secrets. Il remplace les modifications de `airflow.cfg`
(dossier des DAG, exemples désactivés, serveur mail) et n'est **jamais** commité.

**À recharger avec `source .env` dans chaque nouveau terminal, depuis le dossier du projet**
(le dossier des DAG est défini par rapport au dossier courant).

| Variable | Rôle |
|---|---|
| `MODE` | `mock` (données de `data/`) ou `piste` (vraie API) |
| `PISTE_CLIENT_ID`, `PISTE_CLIENT_SECRET` | Identifiants de l'application PISTE (mode `piste`) |
| `ENVOI_MAIL` | `1` : envoi réel des mails ; `0` : mail seulement écrit dans les logs |
| `MAIL_DESTINATAIRES` | Adresse(s) qui reçoivent la veille, séparées par des virgules |
| `SMTP_USER`, `SMTP_PASSWORD`, `SMTP_MAIL_FROM` | Compte mail de l'université : identifiant ENT, mot de passe, adresse d'expéditeur |
| `AIRFLOW__...`, `AIRFLOW_CONN_SMTP_DEFAULT` | Réglages d'Airflow, déjà remplis dans le modèle |

Un mot de passe qui contient des caractères spéciaux (`$ ! & # *`, espace…) s'écrit entre
guillemets simples : `export SMTP_PASSWORD='...'`.

### Utiliser la vraie API (`MODE=piste`)
1. Créer un compte sur [piste.gouv.fr](https://piste.gouv.fr) et accepter les CGU de PISTE.
2. Dans l'onglet des CGU des API, accepter les CGU de **JUDILIBRE** pour l'environnement
   **Sandbox** (celui des adresses utilisées dans `utils/config.py`).
3. Créer une application (Sandbox), y cocher JUDILIBRE, puis enregistrer.
4. Copier le Client ID et le Client Secret de l'application dans le `.env`, avec `MODE=piste`.
5. Tester : `airflow dags test veille_juri 2026-12-03` (un jour où la Cour a rendu des décisions).

Les chambres civiles ne rendent pas de décisions tous les jours : un run sur un week-end ou un
jour sans audience renvoie normalement 0 décision.

### Envoyer de vrais mails (`ENVOI_MAIL=1`)
Remplir `MAIL_DESTINATAIRES` et les trois variables `SMTP_...`, mettre `ENVOI_MAIL=1`, puis
`source .env` avant de lancer le DAG. Le serveur utilisé est `smtp.univ-poitiers.fr` (port 465).

## 11. Utilisation

Toutes les commandes se lancent depuis le dossier du projet, après `source .venv/bin/activate`
et `source .env`.

| Commande | Effet |
|---|---|
| `airflow standalone` | Lance Airflow : interface sur http://localhost:8080 et planificateur. À garder dans un terminal dédié |
| `airflow dags test veille_juri 2026-12-08` | Un run complet du DAG pour une date, dans le terminal |
| `airflow tasks test veille_juri transform 2026-12-08` | Une seule tâche du DAG |
| `pytest` | Les tests |
| `python demo_ventes_doubles.py` | La démonstration des doublons (base en mémoire) |
| `rm -rf data_warehouse.sqlite staging output logs` | Repartir de zéro (efface base, Excel et logs du projet) |
| `airflow dags delete veille_juri -y` | Vide l'historique des runs dans l'interface (le DAG réapparaît seul) |

Interface : utilisateur `admin`, mot de passe dans
`~/airflow/simple_auth_manager_passwords.json.generated`. Le DAG est en pause par défaut :
l'activer lance des runs automatiques à 7 h. Les runs de `airflow dags test` apparaissent quand
même dans l'interface.

Pour suivre un run : `grep BILAN logs/pipeline.log`, `cat logs/quarantine.log`, et la table `runs` :

```bash
sqlite3 data_warehouse.sqlite "SELECT date_donnees, statut, tentatives_api, total_api, inserees FROM runs"
```

## 12. Scénarios de démonstration

Données de `data/` (`MODE=mock`), à partir d'une base vide.

| # | Scénario | Commande | Résultat attendu |
|---|---|---|---|
| 1 | Run normal | `airflow dags test veille_juri 2026-12-08` | 17 décisions reçues, 2 en quarantaine (date invalide, chambre sociale), 1 doublon retiré, 14 chargées. Excel dans `output/` |
| 2 | **Risque 1** : relance | Relancer la même commande | `BILAN ... insérées=0 \| doublons évités=14 \| lignes en base 14 -> 14` |
| 3 | **Risque 1** : ce qu'on évite | `python demo_ventes_doubles.py` | Notre chargement : 14 puis 14 lignes. `to_sql(if_exists="append")` seul : 14 puis **28** |
| 4 | Rejouer une étape sans rappeler l'API | `airflow tasks test veille_juri transform 2026-12-08` | `transform` relit la copie de `staging/` |
| 5 | **Risque 2** : API en panne | `SIMULER_PANNE=1 airflow dags test veille_juri 2026-12-09` | 4 essais (environ 70 s), puis branche dégradée : mail « DONNÉES NON À JOUR », statut `DÉGRADÉ`. Nécessite un Excel précédent (scénario 1) |
| 6 | **Risque 1** : données incomplètes | `airflow dags test veille_juri 2026-12-10` | L'API annonce 12 décisions et en renvoie 9 : warning `CONTRÔLE extract`, complétude 75 % |
| 7 | **Fuite** : secret commité | voir ci-dessous | Commit refusé par gitleaks |

En `MODE=piste`, le scénario 5 se reproduit en coupant le réseau.

Démonstration gitleaks (après `pre-commit install`, qui télécharge gitleaks au premier usage) :

```bash
echo "PISTE_CLIENT_SECRET=$(openssl rand -base64 24 | tr -dc 'A-Za-z0-9')" > fuite.txt   # faux secret aléatoire
git add fuite.txt && git commit -m "test"     # -> refusé par gitleaks
git reset -q fuite.txt && rm fuite.txt
```

## 13. Tests

```bash
pytest
```

| Test | Ce qu'il vérifie |
|---|---|
| `test_transform_renvoie_un_dataframe` | Le résultat est un DataFrame, sans texte intégral |
| `test_quarantaine_et_doublons` | 17 lignes → 14 valides, 2 en quarantaine, 1 doublon |
| `test_normalisation_des_dates` | Les deux formats de date, et une date invalide |
| `test_bout_en_bout_aucune_perte` | Ce qui est relu en base est égal au DataFrame transformé (`equals`) |
| `test_relance_sans_doublon` | Charger deux fois le même jour ne duplique rien |
| `test_aucune_donnee` | Un jour sans décision ne plante pas |

Les tests utilisent une base temporaire : ils ne modifient pas `data_warehouse.sqlite`.

## 14. Dépannage

| Symptôme | Cause et solution |
|---|---|
| `command not found: airflow` | L'environnement n'est pas activé : `source .venv/bin/activate` |
| DAG `veille_juri` introuvable, ou Airflow charge des DAG `example_…` | Le `.env` n'est pas chargé dans ce terminal : `source .env` depuis le dossier du projet |
| Une commande collée ne fait rien ou se comporte bizarrement | Ne pas coller les commentaires `# …` : zsh les prend pour des arguments |
| http://localhost:8080 ne répond pas | `airflow standalone` ne tourne plus (terminal fermé ou Ctrl+C) : le relancer dans un terminal dédié. Port occupé : `lsof -ti:8080 \| xargs kill` |
| 404 sur une page de run dans l'interface | Relancer `airflow dags test` sur une même date remplace le run précédent : ouvrir le dernier run |
| 0 décision en `MODE=piste` | Normal un week-end ou un jour sans audience des chambres civiles |
| `FileNotFoundError` dans `alerte_api_down` | Aucun Excel précédent : faire d'abord un run normal |
| Le premier run affiche déjà `insérées=0` | La base n'est pas vide : `rm -rf data_warehouse.sqlite staging output logs` |
| Mail : `535 authentication failed` | Identifiant ENT ou mot de passe incorrect dans le `.env` |
| Mail : `timed out` | Le serveur ne répond plus, souvent après plusieurs échecs de connexion (blocage temporaire) : corriger les identifiants, attendre, puis réessayer une seule fois |

## 15. Limites

- Les données du mode `mock` sont fictives. Les liens vers courdecassation.fr n'apparaissent
  qu'en `MODE=piste`.
- SQLite et `airflow standalone` conviennent pour un projet de cours, pas pour la production.
- `/export` est appelé avec 1000 décisions au maximum par jour, sans pagination.
- Les CGU demandent aussi d'indiquer la formation de la chambre : elle n'est pas encore dans l'Excel.
