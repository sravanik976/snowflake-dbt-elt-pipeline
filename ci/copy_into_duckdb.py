"""
Local stand-in for Snowflake COPY INTO: loads landed Parquet files into the
DuckDB raw schema, appending _source_file / _loaded_at the same way the
Snowflake COPY does, and skipping files that were already loaded.

    python ci/copy_into_duckdb.py --landing ./data/landing --db ./data/ci.duckdb
"""
from __future__ import annotations

import argparse
from pathlib import Path

import duckdb

TABLES = ["taxi_zones", "trips"]


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--landing", default="./data/landing")
    p.add_argument("--db", default="./data/ci.duckdb")
    args = p.parse_args()

    Path(args.db).parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(args.db)
    con.execute("create schema if not exists raw_tlc")
    con.execute("""
        create table if not exists raw_tlc._load_history (
            table_name varchar, source_file varchar, row_count bigint, loaded_at timestamptz
        )
    """)

    for table in TABLES:
        files = sorted(str(f) for f in Path(args.landing).glob(f"tlc/{table}/load_date=*/*.parquet"))
        loaded = {r[0] for r in con.execute(
            "select source_file from raw_tlc._load_history where table_name = ?", [table]).fetchall()}
        new_files = [f for f in files if f not in loaded]
        if not new_files:
            print(f"{table}: nothing new")
            continue

        exists = con.execute(
            "select count(*) from information_schema.tables where table_schema='raw_tlc' and table_name=?",
            [table]).fetchone()[0]

        for f in new_files:
            select = (
                "select *, ? as _source_file, current_timestamp as _loaded_at "
                "from read_parquet(?)"
            )
            if not exists:
                con.execute(f"create table raw_tlc.{table} as {select}", [f, f])
                exists = 1
            else:
                con.execute(f"insert into raw_tlc.{table} by name {select}", [f, f])
            n = con.execute("select count(*) from read_parquet(?)", [f]).fetchone()[0]
            con.execute("insert into raw_tlc._load_history values (?, ?, ?, current_timestamp)", [table, f, n])
            print(f"{table}: loaded {n} rows from {Path(f).name}")

    con.close()


if __name__ == "__main__":
    main()
