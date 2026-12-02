"""Démo du risque n°1 (Perte / Duplication), cas « Ventes doubles » du cours.

On charge DEUX FOIS le même jour :
  1. avec le load idempotent du projet (clé primaire + ON CONFLICT DO UPDATE) ;
  2. avec un to_sql(if_exists="append") naïf, sans clé.

    python scripts/demo_ventes_doubles.py [2026-12-08]

La démo travaille sur une base à part (output/demo_ventes_doubles.sqlite)
pour ne pas polluer data_warehouse.sqlite.
"""
import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from sqlalchemy import create_engine, text  # noqa: E402

from veille_juri import config, etl  # noqa: E402
from veille_juri.api import JudilibreClient  # noqa: E402
from veille_juri.logs import get_logger  # noqa: E402


def main():
    ds = sys.argv[1] if len(sys.argv) > 1 else "2026-12-08"
    logging.basicConfig(level=logging.INFO, format="%(levelname)s : %(message)s")
    log = get_logger("demo_ventes_doubles")

    base = config.OUTPUT_DIR / "demo_ventes_doubles.sqlite"
    base.parent.mkdir(parents=True, exist_ok=True)
    base.unlink(missing_ok=True)
    engine = create_engine(f"sqlite:///{base}")

    client = JudilibreClient.depuis_config(log)
    ext = etl.extract(client, ds, log)
    df, _ = etl.transform(ext["staging"], ds, "demo", log)

    print("\n=== 1. Load idempotent (clé primaire + upsert) ===")
    for essai in (1, 2):
        stats = etl.load(df, engine, f"demo_run_{essai}", log, extraites=ext["extraites"])
        print(f"  Run {essai} : insérées={stats['inserees']:>3} | doublons évités={stats['doublons_evites']:>3}"
              f" | lignes en base={stats['apres']}")

    print("\n=== 2. Load naïf : to_sql(if_exists='append') ===")
    for essai in (1, 2):
        total = etl.load_naif(df, engine)
        print(f"  Run {essai} : lignes en base={total}")

    with engine.connect() as conn:
        doublons = conn.execute(text(
            "SELECT COUNT(*) - COUNT(DISTINCT id) FROM decisions_naif")).scalar_one()
    print(f"\n  -> {doublons} doublons dans la table naïve : les rapports seraient multipliés par deux.\n")


if __name__ == "__main__":
    main()
