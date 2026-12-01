"""
Runs one DAG run in-process with dag.test(): no scheduler or webserver needed.

    python orchestration/run_dag_locally.py 2024-01-15            # simulate that day in the source, target=ci
    python orchestration/run_dag_locally.py 2024-01-16 --no-simulate
"""
import argparse
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

DAGS = Path(__file__).resolve().parent / "dags"
# Airflow 3 only creates runs for DAGs it has parsed from its dags folder
os.environ.setdefault("AIRFLOW__CORE__DAGS_FOLDER", str(DAGS))
os.environ.setdefault("AIRFLOW__CORE__LOAD_EXAMPLES", "False")
sys.path.insert(0, str(DAGS))

from tlc_elt_daily import dag  # noqa: E402


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("date", help="logical date, YYYY-MM-DD")
    p.add_argument("--target", default="ci", choices=["ci", "dev"])
    p.add_argument("--no-simulate", action="store_true")
    args = p.parse_args()

    day = datetime.fromisoformat(args.date).replace(hour=6, tzinfo=timezone.utc)
    run = dag.test(logical_date=day, run_conf={"target": args.target, "simulate_source": not args.no_simulate})
    print(f"dag run {run.run_id}: {run.state}")
    return 0 if str(run.state) in ("success", "DagRunState.SUCCESS") else 1


if __name__ == "__main__":
    sys.exit(main())
