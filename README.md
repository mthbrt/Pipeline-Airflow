# Pipeline-Airflow : veille jurisprudentielle quotidienne

Mini-projet de l'UE12 « Qualité, intégrité et disponibilité des données ».

## Le besoin

La direction juridique d'un assureur veut recevoir chaque matin un Excel avec les décisions
de la veille de la Cour de cassation, pour la **1re chambre civile** (contrats) et la
**2e chambre civile** (assurance, accidents). Les données viennent de l'API Judilibre (PISTE).

## Le DAG

```
                ┌─► extract ─► transform ─► load ─► build_excel ─► send_mail
    check_api ──┤
    (branche)   └─► alerte_api_down ─► send_mail_degrade
```

| Tâche | Ce qu'elle fait |
|---|---|
| `check_api` | Vérifie que l'API répond : jusqu'à 4 essais avec un délai croissant (10 s, 20 s, 40 s). Si elle ne répond toujours pas, passe à la branche dégradée au lieu de planter |
| `extract` | Jeton OAuth2, appel de `/export` pour le jour `{{ ds }}`, sans le texte intégral. Copie brute dans `staging/` avec son empreinte SHA-256. Compare le total annoncé et le nombre reçu |
| `transform` | JSON imbriqué vers DataFrame avec `.get()`, dates normalisées, lignes invalides en quarantaine (`logs/quarantine.log`), doublons retirés |
| `load` | N'insère que les décisions dont l'`id` n'est pas déjà en base (`id` en clé primaire), dans une transaction. Log `BILAN` : extraites, insérées, doublons évités |
| `build_excel` | Excel de 3 onglets avec les 5 KPI |
| `send_mail` | EmailOperator avec l'Excel en pièce jointe |
| `alerte_api_down` | Journalise, passe le run en DÉGRADÉ, renvoie le dernier Excel valide avec « DONNÉES NON À JOUR » |

Si une tâche plante, Airflow la relance 2 fois (`retries`). Si elle échoue encore : `email_on_failure`
et statut **KO** dans la table `runs`.

## L'Excel envoyé (3 onglets, 5 KPI)

| Onglet | Contenu |
|---|---|
| **Synthèse** | KPI 1 : décisions du jour par chambre. KPI 2 : décisions à lire en priorité (publiées au Bulletin). KPI 3 : taux de cassation sur 30 jours = cassations ÷ (cassations + rejets) |
| **Décisions du jour** | Une ligne par décision (date, chambre, numéro, solution, sommaire, thèmes, décision attaquée, lien). Celles publiées au Bulletin sont en premier et surlignées en jaune |
| **Rapport du run** | KPI 4 : complétude = chargées ÷ annoncées par l'API. KPI 5 : statut (OK, DÉGRADÉ, KO), tentatives d'appel à l'API, durée. Historique des 10 derniers runs. Statut en vert si OK, en rouge sinon |

Mise en forme avec openpyxl : en-têtes colorés, largeur des colonnes, texte renvoyé à la ligne, filtres, en-tête figé, liens cliquables. Comme l'exigent les CGU de Judilibre, les onglets Synthèse et Décisions du jour citent la source, « base Open Data de la Cour de cassation (API Judilibre) », et la Synthèse donne la date d'extraction.

## Installation 
```bash
pip install uv
uv venv --python 3.12 .venv
source .venv/bin/activate
uv pip install -r requirements.txt

cp .env.example .env      # puis compléter le .env
source .env               # à refaire dans chaque nouveau terminal
airflow db migrate        # crée ou met à jour la base interne d'Airflow (une seule fois)
airflow standalone        # interface sur http://localhost:8080
```

Le `.env` remplace les modifications de `airflow.cfg` du TD3 (`dags_folder`, `load_examples`,
`smtp_*`) et contient les secrets. Il n'est jamais commité.

- `MODE=mock` (par défaut) : les réponses de l'API sont lues dans `data/` (décisions **fictives**).
  Aucun compte PISTE n'est nécessaire.
- `MODE=piste` : vraie API Judilibre (sandbox PISTE). Il faut renseigner `PISTE_CLIENT_ID` et
  `PISTE_CLIENT_SECRET` (section « OAuth Credentials » de l'application PISTE, après avoir accepté
  les CGU de Judilibre et ajouté l'API à l'application). Test : `airflow dags test veille_juri 2026-12-03`.
- `ENVOI_MAIL=1` : envoi réel avec le compte SEL. Avec `ENVOI_MAIL=0`, le mail est seulement
  écrit dans `logs/pipeline.log`.

## Scénarios de démonstration

Toutes les commandes se lancent dans le dossier du projet, après `source .env`.

| # | Scénario | Commande | Résultat attendu |
|---|---|---|---|
| 1 | Run normal (partir d'une base vide : `rm -f data_warehouse.sqlite`) | `airflow dags test veille_juri 2026-12-08` | 17 décisions reçues, 2 en quarantaine (date invalide, chambre sociale), 1 doublon retiré, 14 chargées. Excel dans `output/` |
| 2 | **Risque 1, Ventes doubles** : relance | Relancer la même commande | Log `BILAN ... insérées=0 \| doublons évités=14 \| lignes en base 14 -> 14` |
| 3 | **Risque 1** : ce qu'on évite | `python demo_ventes_doubles.py` | Notre load : 14 puis 14 lignes. `to_sql(if_exists="append")` seul : 14 puis **28** lignes |
| 4 | Rejouer sans rappeler l'API | `airflow tasks test veille_juri transform 2026-12-08` | `transform` relit la copie de `staging/` |
| 5 | **Risque 2, Météo capricieuse** : API en panne | `SIMULER_PANNE=1 airflow dags test veille_juri 2026-12-09` (en `MODE=piste` : couper le Wi-Fi) | 4 essais de `check_api` avec un délai croissant (10 s, 20 s, 40 s, environ 70 s au total), puis `alerte_api_down` : mail « DONNÉES NON À JOUR » avec le dernier Excel, statut DÉGRADÉ. **Faire le scénario 1 avant** : il faut un Excel précédent à renvoyer |
| 6 | Données incomplètes | `airflow dags test veille_juri 2026-12-10` | L'API annonce 12 décisions et en renvoie 9 : warning `CONTRÔLE extract`, complétude 75 % |
| 7 | **Fuite** : secret commité | voir ci-dessous | Commit refusé par gitleaks |

Démonstration gitleaks :

```bash
pre-commit install
echo "PISTE_CLIENT_SECRET=$(openssl rand -base64 24 | tr -dc 'A-Za-z0-9')" > fuite.txt   # faux secret aléatoire
git add fuite.txt && git commit -m "test"     # -> refusé par gitleaks
rm fuite.txt && git reset fuite.txt
```

Pour suivre le pipeline : `logs/pipeline.log`, `logs/quarantine.log`, et la table `runs`
de `data_warehouse.sqlite`.

## Sécurité

- **Secrets hors du code** : identifiants PISTE et mot de passe SEL dans le `.env` (dans le
  `.gitignore`). Le dépôt ne contient que `.env.example`. gitleaks en pre-commit.
- **Logs propres** : le jeton OAuth2 n'est jamais journalisé. La quarantaine ne note que
  l'identifiant et la raison du rejet.
- **Requêtes SQL paramétrées** et **contraintes** (clé primaire, CHECK).
- **Minimisation** : le texte intégral des décisions n'est pas conservé.
- **Intégrité** : empreinte SHA-256 de la copie de staging et de l'Excel.

## Tests

```bash
pytest
```

6 tests : `transform` renvoie un DataFrame, quarantaine et doublons, dates, bout en bout avec
`equals()` (rien ne se perd au chargement), relance sans doublon, jeu sans aucune donnée.

## Arborescence

```
veille_juri_dag.py       le DAG
utils/veille_etl.py      les fonctions du pipeline
data/                    réponses d'API enregistrées (mode mock)
tests/test_etl.py        tests pytest
demo_ventes_doubles.py   démo du risque 1
```

## Limites

- Les données de démonstration sont fictives. Les liens vers courdecassation.fr n'apparaissent
  qu'en `MODE=piste`.
- SQLite et `airflow standalone` conviennent pour un projet de cours, pas pour la production.
