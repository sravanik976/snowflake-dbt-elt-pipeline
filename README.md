# NYC Taxi ELT: PostgreSQL → S3 → Snowflake with dbt

![ci](https://github.com/sravanik976/snowflake-dbt-elt-pipeline/actions/workflows/ci.yml/badge.svg)

An ELT pipeline that moves transactional trip data from an operational
PostgreSQL database into Snowflake and models it into a star schema with dbt,
orchestrated daily with Apache Airflow. The source data is the NYC TLC yellow
taxi trip record set.

```mermaid
flowchart LR
    A[(PostgreSQL<br/>tlc.trips<br/>tlc.taxi_zones)] -->|incremental extract<br/>on updated_at| B[Python extractor]
    B -->|Parquet, partitioned<br/>by load_date| C[(S3 landing)]
    C -->|COPY INTO<br/>external stage| D[(Snowflake RAW.TLC)]
    D --> E[dbt staging]
    E --> F[dbt intermediate]
    E --> S[snapshot<br/>SCD2 zones]
    S --> G
    F --> G[dbt marts<br/>fact_trips / dim_locations / dim_time]
```

## What's in here

| Path | |
|---|---|
| `source_db/` | OLTP schema for the source Postgres (trips + taxi zones, `updated_at` triggers) |
| `scripts/` | Data download, a daily source-load simulator, zone reclassification script |
| `extract/` | Incremental extractor: Postgres → Parquet → S3 (or local dir), plus the Snowflake `COPY INTO` step |
| `snowflake/` | Warehouse/role setup, storage integration, stage and RAW tables, IAM policy |
| `dbt/` | dbt Core project: staging, intermediate, marts, snapshot, seeds, tests |
| `orchestration/` | Airflow DAG that runs extract → load → dbt daily |
| `ci/` | DuckDB stand-in for `COPY INTO`, used by CI |
| `.github/workflows/ci.yml` | Runs the whole pipeline end to end and `dbt test` on every push |

## Data model

**Staging**: `stg_tlc__trips`, `stg_tlc__taxi_zones`. Renamed, typed, and
deduplicated to the latest version of each source row.

**Intermediate**: `int_trips__validated`. Duration, speed and tip % are
derived here, and every row gets data quality flags (non-positive duration,
negative fares, distance outliers, missing zones, out-of-range dates). Rejected
rows stay queryable here and don't make it into the fact.

**Marts**
- `fact_trips`: one row per valid trip. Incremental, merged on `trip_id`.
- `dim_locations`: taxi zones as SCD Type 2, built from the `snap_taxi_zones` snapshot.
- `dim_time`: hour-grain calendar with day part (AM peak, PM peak, ...).
- `agg_daily_zone_demand`: daily trips/revenue per pickup zone.
- Seeds: `payment_types`, `vendors`, `rate_codes` from the TLC data dictionary.

**Tests**
- Generic: unique / not_null / relationships / accepted_values on keys and codes.
- Custom generic tests: `not_negative`, `value_between`, and `valid_scd2_windows`
  (no overlapping validity windows, exactly one current row per zone).
- Singular tests: dropoff after pickup, fact reconciles to staging, total equals
  the sum of fare components (warn only).
- A dbt unit test for the trip validation logic.
- Source freshness on `_loaded_at`.

## Running it

### Local, no cloud accounts needed

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env            # set LANDING_URI=./data/landing for local

make up                         # Postgres on :5433
make source DAY=2024-01-15      # one day of trips in the source DB
make extract                    # -> ./data/landing/tlc/...
make load-local                 # -> DuckDB raw_tlc schema
make dbt-ci                     # dbt build against DuckDB
```

Then simulate the next day, with some late corrections and a zone being
reclassified, and run it again:

```bash
make source DAY=2024-01-16
python scripts/rezone.py --location-id 246 --service-zone "Boro Zone"
make extract load-local dbt-ci
```

### With the real TLC data

```bash
python scripts/download_tlc.py --months 2024-01
python scripts/load_source.py --date 2024-01-01 \
    --trip-file data/tlc/yellow_tripdata_2024-01.parquet \
    --zone-file data/tlc/taxi_zone_lookup.csv
```

Run it once per day of the month to replay the month as daily batches.

### Snowflake + S3

1. Run `snowflake/01_setup.sql`, then `snowflake/02_stage_and_raw_tables.sql`
   (fill in your bucket and IAM role ARN first).
2. Create the IAM role with `snowflake/aws_iam_policy.json`, then put the
   values from `DESC INTEGRATION s3_tlc_landing` into the role's trust policy.
3. Set `LANDING_URI=s3://<bucket>/raw` and the `SNOWFLAKE_*` variables in `.env`.
4. `make load-snowflake`, then `make dbt-dev`.

A trial account is enough. The warehouse is XS with 60 second auto-suspend.

## Orchestration (Airflow)

`orchestration/dags/tlc_elt_daily.py` runs the pipeline every day at 06:00 UTC:

```
simulate_source_day → extract_to_landing → load.choose_warehouse ─┬─ load.copy_into_duckdb ─────┐
                                                                  └─ load.copy_into_snowflake ──┴→ transform:
    source_freshness → dbt_seed → dbt_run_staging → dbt_snapshot → dbt_run_marts → dbt_test
```

- **Params**: `target` picks the warehouse (`ci` = DuckDB, `dev` = Snowflake) through a branch;
  `simulate_source` inserts a simulated day of trips for the run's date (demo mode).
- **Retries** with exponential backoff on every step except `dbt_test`, which is the quality gate:
  a failed test fails the run and fires the failure callback.
- **`max_active_runs=1`**: the extractor's watermarks are shared state, so two overlapping runs
  would race on them. `catchup=False` for the same reason; history is replayed by the watermark,
  not by backfilling dates.
- **Ordering**: the zone snapshot reads the staging view, so staging is built before the
  snapshot and the marts after it.
- **Separate virtualenvs**: Airflow and dbt pin conflicting dependencies, so tasks run the
  pipeline's own Python and dbt (`PIPELINE_PYTHON`, `DBT_BIN`) through `BashOperator`.

Run it locally without a scheduler:

```bash
python -m venv .venv-airflow
.venv-airflow/bin/pip install -r orchestration/requirements-airflow.txt \
  --constraint https://raw.githubusercontent.com/apache/airflow/constraints-3.3.2/constraints-3.11.txt
export AIRFLOW_HOME=$PWD/.airflow PIPELINE_PYTHON=$PWD/.venv/bin/python DBT_BIN=$PWD/.venv/bin/dbt
.venv-airflow/bin/airflow db migrate
.venv-airflow/bin/python orchestration/run_dag_locally.py 2024-01-15
```

Or with the UI: `.venv-airflow/bin/airflow standalone`, set the DAGs folder to
`orchestration/dags` (`AIRFLOW__CORE__DAGS_FOLDER`), and trigger `tlc_elt_daily` with params.

## CI

`.github/workflows/ci.yml` runs on every push and pull request:

1. pytest for the extractor
2. Starts Postgres as a service container and creates the source schema
3. Day 1: loads trips, extracts to Parquet, loads to DuckDB, `dbt build`
4. Day 2: new trips, corrections to earlier trips, one zone reclassified;
   extract, `dbt snapshot`, incremental `dbt run`
5. `dbt test`
6. Asserts the zone change shows up as two versions in `dim_locations`

A second job installs Airflow in its own virtualenv and runs the DAG with
`dag.test()` for two consecutive days, with a zone reclassified in between.

CI runs against DuckDB so it needs no credentials and costs nothing. The
models use cross-database macros (`dbt.datediff`, `dbt.date_spine`,
`adapter.dispatch` for day-of-week), so the same SQL runs on Snowflake.

## Design notes

**Watermark plus lookback, not just a watermark.** `updated_at` is stamped
with `now()`, which in Postgres is the transaction *start* time. A long
transaction can commit a row with a timestamp older than the watermark the
previous run already saved, and a plain `> watermark` filter would skip it
forever. The extractor re-reads a configurable window (10 minutes for trips)
behind the watermark. That creates duplicates in RAW on purpose, and staging
keeps the latest version per key.

**Watermark is saved last.** It only moves after every file for the table has
been written, so a failed run can just be re-run. `COPY INTO` skips files it
has already loaded, so the load step is also safe to repeat.

**Append-only RAW.** RAW is never updated. Every version of a row is kept with
`_batch_id`, `_source_file` and `_loaded_at`. That makes replays and audits
easy, and dedup happens in one place (staging).

**Incremental fact with a lookback and merge.** `fact_trips` picks up rows
whose `_loaded_at` is newer than the table's max minus 3 hours, and merges on
`trip_id`. A trip that's corrected in the source (for example a late tip
adjustment) is updated in place instead of duplicated. Snowflake uses `merge`;
DuckDB uses `delete+insert`.

**SCD2 join on the trip's time.** The fact joins `dim_locations` on
`location_id` and `pickup_at` between `valid_from` and `valid_to`, so a trip
keeps the zone attributes that applied when it happened. The first version of
each zone is back-dated to 1900-01-01, because the snapshot only starts
recording when the pipeline goes live and older trips still need a match.

**Bad rows are flagged, not deleted.** They stay in `int_trips__validated`
with the reason, so data quality can be reported on rather than silently
filtered out.

## Possible extensions

- Snowpipe with S3 event notifications instead of a scheduled `COPY`
- Run the dbt job against Snowflake from Actions on merge to `main` (prod target)
- Handle hard deletes in the source (soft-delete flag or CDC with Debezium)
