DAY ?= 2024-01-15
TRIPS ?= 20000

.PHONY: up down source extract load-snowflake load-local dbt-ci dbt-dev airflow-run test clean

up:
	docker compose up -d
	@until docker exec tlc-source-db pg_isready -U tlc -d tlc_oltp >/dev/null 2>&1; do sleep 1; done

down:
	docker compose down

# one simulated business day in the source system
source:
	python scripts/load_source.py --date $(DAY) --synthetic --trips $(TRIPS)

extract:
	python -m extract.run

# extract and COPY INTO Snowflake (needs .env with AWS + Snowflake settings)
load-snowflake:
	python -m extract.run --load-snowflake

# local warehouse: land files into DuckDB and run dbt against it
load-local:
	python ci/copy_into_duckdb.py --landing ./data/landing --db ./data/ci.duckdb

dbt-ci:
	cd dbt && DBT_TARGET=ci dbt build --profiles-dir .

dbt-dev:
	cd dbt && DBT_TARGET=dev dbt build --profiles-dir .

# one Airflow DAG run in-process (dag.test); needs the Airflow venv, see orchestration/
airflow-run:
	python orchestration/run_dag_locally.py $(DAY)

test:
	pytest -q

clean:
	rm -rf data dbt/target dbt/logs
