"""
    python -m extract.run                      # extract all tables to LANDING_URI
    python -m extract.run --tables trips       # just one table
    python -m extract.run --load-snowflake     # extract, then COPY INTO RAW
"""
from __future__ import annotations

import argparse
import logging
import os
import sys

from dotenv import load_dotenv
from sqlalchemy import create_engine

from .extractor import extract_table
from .storage import Landing, WatermarkStore
from .tables import TABLES


def source_url() -> str:
    return (
        "postgresql+psycopg2://"
        f"{os.getenv('SOURCE_DB_USER', 'tlc')}:{os.getenv('SOURCE_DB_PASSWORD', 'tlc')}"
        f"@{os.getenv('SOURCE_DB_HOST', 'localhost')}:{os.getenv('SOURCE_DB_PORT', '5433')}"
        f"/{os.getenv('SOURCE_DB_NAME', 'tlc_oltp')}"
    )


def main(argv=None) -> int:
    load_dotenv()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s - %(message)s")

    p = argparse.ArgumentParser()
    p.add_argument("--tables", nargs="+", default=list(TABLES), choices=list(TABLES))
    p.add_argument("--landing", default=os.getenv("LANDING_URI", "./data/landing"))
    p.add_argument("--state", default=os.getenv("STATE_URI", "./data/state/watermarks.json"))
    p.add_argument("--load-snowflake", action="store_true")
    args = p.parse_args(argv)

    engine = create_engine(source_url(), pool_pre_ping=True)
    landing, state = Landing(args.landing), WatermarkStore(args.state)

    # zones first so a new trip never lands before the zone it points at
    order = sorted(args.tables, key=lambda n: 0 if n == "taxi_zones" else 1)
    for name in order:
        extract_table(engine, TABLES[name], landing, state)

    if args.load_snowflake:
        from .snowflake_loader import copy_into_raw
        copy_into_raw(order)
    return 0


if __name__ == "__main__":
    sys.exit(main())
