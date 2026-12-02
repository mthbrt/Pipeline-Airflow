#!/usr/bin/env bash
# Démo « Fuite de données » : gitleaks refuse un commit contenant un secret.
# Prérequis : dépôt git initialisé et `pre-commit install` lancé.
#
#   bash scripts/demo_fuite_secret.sh
set -uo pipefail
cd "$(dirname "$0")/.."

FICHIER="config_oubliee.py"
# Faux secret, généré à la volée : il n'a jamais existé chez PISTE.
FAUX_SECRET="$(python3 -c 'import secrets; print(secrets.token_hex(20))')"
printf 'PISTE_CLIENT_SECRET = "%s"\n' "$FAUX_SECRET" > "$FICHIER"

git add "$FICHIER"
echo ">>> Tentative de commit d'un fichier contenant un client_secret en clair..."
if git commit -m "test: commit avec un secret" ; then
  echo ">>> ATTENTION : le commit est passé, le hook gitleaks n'est pas installé (pre-commit install)."
  git reset --soft HEAD~1
else
  echo ">>> Commit REFUSÉ par gitleaks : le secret n'est pas entré dans l'historique Git."
fi

git restore --staged "$FICHIER" 2>/dev/null || git reset -q "$FICHIER"
rm -f "$FICHIER"
