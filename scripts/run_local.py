"""Exécute le pipeline sans Airflow (même code métier que le DAG).

Exemples :
    python scripts/run_local.py 2026-12-08
    python scripts/run_local.py --debut 2026-11-09 --fin 2026-12-07   # amorcer 30 jours d'historique
    python scripts/run_local.py 2026-12-09 --panne                     # forcer le mode dégradé

Utile pour amorcer l'historique (taux de cassation sur 30 jours) avant la démo,
ou pour vérifier le pipeline sans lancer Airflow.
"""
import argparse
import logging
import sys
from datetime import date, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from sqlalchemy import create_engine  # noqa: E402

from veille_juri import config, etl, rapport, runs  # noqa: E402
from veille_juri.api import JudilibreClient  # noqa: E402
from veille_juri.logs import get_logger  # noqa: E402


def executer(ds, engine, panne=False, rejouer=False):
    run_id = f"local__{ds}"
    log = get_logger(run_id)
    client = JudilibreClient.depuis_config(log)
    client.simuler_panne = client.simuler_panne or panne
    runs.demarrer(engine, run_id, ds, client.mode)

    if not client.healthcheck():
        log.error("CHECK_API | API indisponible -> mode dégradé")
        run = runs.cloturer(engine, run_id, "DEGRADE", message="API indisponible : dernier Excel valide renvoyé")
        infos = rapport.construire_excel_degrade(engine, ds, run)
        runs.enregistrer(engine, run_id, fichier_excel=infos["excel"], sha256_excel=infos["sha256_excel"])
        return "DÉGRADÉ", infos["excel"]

    ext = etl.extract(client, ds, log, rejouer=rejouer)
    df, tra = etl.transform(ext["staging"], ds, run_id, log)
    loa = etl.load(df, engine, run_id, log, extraites=ext["extraites"])
    etl.controle_rapprochement(ext, tra, loa, log)
    completude, _ = rapport.indicateurs_run({}, ext, tra, loa)
    run = runs.cloturer(engine, run_id, "OK", completude=completude, total_api=ext["total_api"],
                        extraites=ext["extraites"], quarantaine=tra["quarantaine"],
                        doublons_lot=tra["doublons_lot"], inserees=loa["inserees"],
                        doublons_evites=loa["doublons_evites"], message="Run complet (local)")
    infos = rapport.construire_excel(engine, ds, run, ext, tra, loa)
    runs.enregistrer(engine, run_id, fichier_excel=infos["excel"], sha256_excel=infos["sha256_excel"])
    log.info("BUILD_EXCEL | %s | sha256=%s", Path(infos["excel"]).name, infos["sha256_excel"])
    return "OK", infos["excel"]


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("date", nargs="?", help="date des données AAAA-MM-JJ")
    parser.add_argument("--debut", help="première date d'une plage")
    parser.add_argument("--fin", help="dernière date d'une plage")
    parser.add_argument("--panne", action="store_true", help="simuler une API indisponible")
    parser.add_argument("--rejouer", action="store_true", help="relire le staging sans appeler l'API")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(levelname)s : %(message)s")
    if args.debut and args.fin:
        debut, fin = date.fromisoformat(args.debut), date.fromisoformat(args.fin)
        jours = [(debut + timedelta(days=i)).isoformat() for i in range((fin - debut).days + 1)]
    elif args.date:
        jours = [etl.date_iso(args.date)]
    else:
        parser.error("indiquer une date ou --debut/--fin")

    engine = create_engine(config.database_url())
    for ds in jours:
        statut, fichier = executer(ds, engine, panne=args.panne, rejouer=args.rejouer)
        print(f"{ds} : {statut} -> {fichier}")


if __name__ == "__main__":
    main()
