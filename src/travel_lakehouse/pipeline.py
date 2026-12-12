"""CLI para rodar o projeto Dataform localmente no DuckDB (sem GCP).

Uso:
    python -m travel_lakehouse.pipeline --landing data/landing --db data/lakehouse.duckdb
    python -m travel_lakehouse.pipeline --full-refresh
    python -m travel_lakehouse.pipeline --compile fct_trip_cost   # mostra o SQL compilado
"""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

from travel_lakehouse.dataform_local import Project, compile_sql, connect, register_landing, run_project

ROOT = Path(__file__).resolve().parents[2]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Executa as camadas bronze/silver/gold no DuckDB.")
    parser.add_argument("--landing", type=Path, default=Path(os.getenv("LANDING_DIR", "data/landing")))
    parser.add_argument("--db", default=os.getenv("DUCKDB_PATH", "data/lakehouse.duckdb"))
    parser.add_argument("--dataform-dir", type=Path, default=ROOT / "dataform")
    parser.add_argument("--full-refresh", action="store_true", help="recria tabelas incrementais")
    parser.add_argument("--compile", metavar="ACAO", help="apenas imprime o SQL DuckDB compilado da acao")
    args = parser.parse_args(argv)

    project = Project.load(args.dataform_dir)
    if args.compile:
        action = project.actions[args.compile]
        print(compile_sql(action, project.targets(), incremental=False))
        return 0

    Path(args.db).parent.mkdir(parents=True, exist_ok=True)
    con = connect(args.db)
    register_landing(con, args.landing)
    result = run_project(con, project, full_refresh=args.full_refresh)

    print("Tabelas")
    for target, rows in result.tables.items():
        print(f"  {target:<45} {rows:>7} linhas")
    print("Assertions")
    for name, failures in result.assertions.items():
        print(f"  [{'FALHOU' if failures else 'ok':>6}] {name}" + (f" ({failures} linhas)" if failures else ""))
    if result.failed_assertions:
        print(f"{len(result.failed_assertions)} assertion(s) falharam", file=sys.stderr)
        return 1
    print(f"Pipeline concluido: {len(result.tables)} tabelas, {len(result.assertions)} assertions ok")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
