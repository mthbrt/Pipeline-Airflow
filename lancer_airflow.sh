#!/usr/bin/env bash
# Lance Airflow pour le projet, avec la configuration du .env.
#
#   ./lancer_airflow.sh                                   -> airflow standalone (UI sur :8080)
#   ./lancer_airflow.sh dags test veille_juri 2026-12-08  -> n'importe quelle commande airflow
#
# Équivalent des réglages faits à la main dans airflow.cfg au TD3 (dags_folder,
# load_examples, smtp_*), mais par variables d'environnement AIRFLOW__SECTION__CLE :
# aucun mot de passe n'est écrit dans un fichier de configuration.
set -euo pipefail
cd "$(dirname "$0")"
PROJET="$(pwd)"

if [ ! -f .env ]; then
  echo "Fichier .env absent : cp .env.example .env puis complétez-le." >&2
  exit 1
fi
set -a; source .env; set +a

if [ -f .venv/bin/activate ]; then source .venv/bin/activate; fi

# Base Airflow hors de OneDrive (évite les conflits de synchronisation) et séparée du TD3.
export AIRFLOW_HOME="${AIRFLOW_HOME:-$HOME/airflow_veille_juri}"
export AIRFLOW__CORE__DAGS_FOLDER="$PROJET/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW__WEBSERVER__ENABLE_PROXY_FIX=True

# SMTP du compte SEL (TD3) : pour email_on_failure ...
export AIRFLOW__SMTP__SMTP_HOST="${SMTP_HOST:-smtp.univ-poitiers.fr}"
export AIRFLOW__SMTP__SMTP_PORT="${SMTP_PORT:-465}"
export AIRFLOW__SMTP__SMTP_SSL=True
export AIRFLOW__SMTP__SMTP_STARTTLS=False
export AIRFLOW__SMTP__SMTP_USER="${SMTP_USER:-}"
export AIRFLOW__SMTP__SMTP_PASSWORD="${SMTP_PASSWORD:-}"
export AIRFLOW__SMTP__SMTP_MAIL_FROM="${SMTP_MAIL_FROM:-}"
# ... et la Connection smtp_default utilisée par l'EmailOperator (provider smtp).
export AIRFLOW_CONN_SMTP_DEFAULT="$(python - <<'EOF'
import json, os
print(json.dumps({
    "conn_type": "smtp",
    "host": os.environ.get("SMTP_HOST", "smtp.univ-poitiers.fr"),
    "port": int(os.environ.get("SMTP_PORT", "465")),
    "login": os.environ.get("SMTP_USER", ""),
    "password": os.environ.get("SMTP_PASSWORD", ""),
    "extra": {"disable_ssl": False, "disable_tls": True,
              "from_email": os.environ.get("SMTP_MAIL_FROM", "")},
}))
EOF
)"

if [ ! -f "$AIRFLOW_HOME/airflow.db" ]; then
  airflow db migrate
fi

if [ $# -eq 0 ]; then
  exec airflow standalone
fi
exec airflow "$@"
