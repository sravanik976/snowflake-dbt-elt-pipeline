"""
Daily ELT run: extract from the source Postgres -> land Parquet -> load the
warehouse -> dbt snapshot / run / test.

The pipeline code lives in its own virtualenv (dbt and Airflow pin
conflicting dependencies), so every step is a shell command run with that
environment:

    PIPELINE_HOME    repo root                     (default: two levels up from this file)
    PIPELINE_PYTHON  python of the pipeline venv   (default: python on PATH)
    DBT_BIN          dbt of the pipeline venv      (default: dbt on PATH)

Trigger params:
    target           "ci"  -> DuckDB warehouse, no cloud needed
                     "dev" -> Snowflake (needs the SNOWFLAKE_* / AWS settings in .env)
    simulate_source  insert one simulated day of trips for the run's logical
                     date first (demo mode; leave off against a real source)
"""
from __future__ import annotations

import logging
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import BranchPythonOperator
from airflow.sdk import DAG, Param, TaskGroup

log = logging.getLogger(__name__)

PIPELINE_HOME = os.getenv("PIPELINE_HOME", str(Path(__file__).resolve().parents[2]))
PY = os.getenv("PIPELINE_PYTHON", "python")
DBT = os.getenv("DBT_BIN", "dbt")

# every command runs from the repo root with the pipeline's settings
ENV = {
    "PIPELINE_HOME": PIPELINE_HOME,
    "DBT_TARGET": "{{ params.target }}",
    "DBT_PROFILES_DIR": f"{PIPELINE_HOME}/dbt",
    "DUCKDB_PATH": f"{PIPELINE_HOME}/data/ci.duckdb",
}


def notify_failure(context) -> None:
    ti = context["task_instance"]
    log.error("ELT task failed: %s.%s (run %s, try %s)",
              ti.dag_id, ti.task_id, context["run_id"], ti.try_number)


def choose_loader(**context) -> str:
    return "load.copy_into_snowflake" if context["params"]["target"] == "dev" else "load.copy_into_duckdb"


def bash(task_id: str, command: str, **kw) -> BashOperator:
    return BashOperator(
        task_id=task_id,
        bash_command=f"cd {PIPELINE_HOME} && {command}",
        env=ENV,
        append_env=True,  # keep PATH, .env-derived variables, etc.
        **kw,
    )


with DAG(
    dag_id="tlc_elt_daily",
    description="Postgres -> S3/Parquet -> warehouse -> dbt (staging, snapshot, marts, tests)",
    schedule="0 6 * * *",
    start_date=datetime(2024, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    # watermarks are shared state: two overlapping runs would race on them
    max_active_runs=1,
    default_args={
        "owner": "data-engineering",
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
        "retry_exponential_backoff": True,
        "execution_timeout": timedelta(hours=1),
        "on_failure_callback": notify_failure,
    },
    params={
        "target": Param("ci", enum=["ci", "dev"], description="ci = DuckDB, dev = Snowflake"),
        "simulate_source": Param(False, type="boolean", description="insert a simulated day of trips first"),
    },
    tags=["elt", "dbt", "tlc"],
    doc_md=__doc__,
) as dag:

    simulate_source = bash(
        "simulate_source_day",
        "{% if params.simulate_source %}"
        f"{PY} scripts/load_source.py --date {{{{ ds }}}} --synthetic --trips 5000"
        "{% else %}echo 'simulate_source is off, using the source as it is'{% endif %}",
        retries=0,
    )

    extract = bash("extract_to_landing", f"{PY} -m extract.run")

    with TaskGroup("load") as load:
        pick = BranchPythonOperator(task_id="choose_warehouse", python_callable=choose_loader)
        duckdb = bash("copy_into_duckdb",
                      f"{PY} ci/copy_into_duckdb.py --landing ./data/landing --db ./data/ci.duckdb")
        snowflake = bash("copy_into_snowflake", f"{PY} -m extract.snowflake_loader")
        pick >> [duckdb, snowflake]

    with TaskGroup("transform") as transform:
        # freshness warns rather than blocks: a quiet source day is not a failure
        freshness = bash("source_freshness",
                         f"cd dbt && ({DBT} source freshness || echo 'freshness check returned warnings')",
                         trigger_rule="none_failed_min_one_success")
        seed = bash("dbt_seed", f"cd dbt && {DBT} seed")
        # the zone snapshot reads stg_tlc__taxi_zones, so staging is built first
        staging = bash("dbt_run_staging", f"cd dbt && {DBT} run --select staging")
        snapshot = bash("dbt_snapshot", f"cd dbt && {DBT} snapshot")
        marts = bash("dbt_run_marts", f"cd dbt && {DBT} run --exclude staging")
        # tests are the quality gate: a failure here fails the DAG run and alerts
        test = bash("dbt_test", f"cd dbt && {DBT} test", retries=0)
        freshness >> seed >> staging >> snapshot >> marts >> test

    simulate_source >> extract >> load >> transform


if __name__ == "__main__":
    dag.test()
