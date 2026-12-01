"""
Loads landed Parquet files into the Snowflake RAW layer with COPY INTO.

COPY keeps 64 days of load metadata per table, so re-running it over the
same stage path only picks up files it hasn't loaded yet.
"""
from __future__ import annotations

import logging
import os

log = logging.getLogger(__name__)

RAW_TABLES = {
    "trips": "TRIPS",
    "taxi_zones": "TAXI_ZONES",
}


def copy_statement(table: str, stage: str) -> str:
    target = RAW_TABLES[table]
    return f"""
copy into {target}
from @{stage}/tlc/{table}/
file_format = (type = parquet)
match_by_column_name = case_insensitive
include_metadata = (_source_file = metadata$filename, _loaded_at = metadata$start_scan_time)
pattern = '.*[.]parquet'
on_error = abort_statement
""".strip()


def connect():
    import snowflake.connector

    return snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        password=os.environ["SNOWFLAKE_PASSWORD"],
        role=os.getenv("SNOWFLAKE_ROLE"),
        warehouse=os.getenv("SNOWFLAKE_WAREHOUSE"),
        database=os.getenv("SNOWFLAKE_DATABASE", "RAW"),
        schema=os.getenv("SNOWFLAKE_SCHEMA", "TLC"),
    )


def copy_into_raw(tables: list[str]) -> dict[str, int]:
    stage = os.getenv("SNOWFLAKE_STAGE", "RAW.TLC.LANDING_STAGE")
    loaded = {}
    with connect() as conn, conn.cursor() as cur:
        for t in tables:
            cur.execute(copy_statement(t, stage))
            results = cur.fetchall()
            # each row: file, status, rows_parsed, rows_loaded, ...
            n = sum(r[3] for r in results if len(r) > 3 and isinstance(r[3], int))
            loaded[t] = n
            log.info("COPY %s: %d file(s), %d row(s)", t, len(results), n)
    return loaded


if __name__ == "__main__":
    # load step on its own, e.g. as a separate Airflow task after extraction
    from dotenv import load_dotenv

    load_dotenv()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s - %(message)s")
    copy_into_raw(["taxi_zones", "trips"])
