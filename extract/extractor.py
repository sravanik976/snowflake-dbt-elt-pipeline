"""
Incremental extraction from the source Postgres into the landing zone.

Window for each run:
    lower = last watermark - lookback      (re-reads a few minutes on purpose)
    upper = source now() at start of run   (fixed so the run is repeatable)

Rows are selected with lower < cursor <= upper. The lookback covers rows
whose transaction started before the previous run but committed after it;
`updated_at = now()` is stamped at transaction start, so without it those
rows would be skipped. Re-reading means some rows land twice, which is
fine: the dbt staging model keeps the latest version per primary key.
"""
from __future__ import annotations

import logging
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

import pandas as pd
import pyarrow as pa
from sqlalchemy import text
from sqlalchemy.engine import Engine

from .storage import Landing, WatermarkStore
from .tables import SourceTable

log = logging.getLogger(__name__)

EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


@dataclass
class ExtractResult:
    table: str
    batch_id: str
    lower: datetime
    upper: datetime
    rows: int
    files: list[str]


def build_query(t: SourceTable) -> str:
    cols = ", ".join(t.columns)
    return (
        f"select {cols} from {t.fqn} "
        f"where {t.cursor_column} > :lower and {t.cursor_column} <= :upper "
        f"order by {t.cursor_column}, {t.primary_key}"
    )


def extraction_window(previous: datetime | None, upper: datetime, lookback_minutes: int) -> tuple[datetime, datetime]:
    if previous is None:
        return EPOCH, upper
    lower = previous - timedelta(minutes=lookback_minutes)
    return lower, upper


def partition_key(t: SourceTable, load_date: str, batch_id: str, part: int) -> str:
    return f"tlc/{t.name}/load_date={load_date}/{t.name}_{batch_id}_{part:04d}.parquet"


def to_arrow(df: pd.DataFrame, t: SourceTable, batch_id: str, extracted_at: datetime) -> pa.Table:
    df = df.copy()
    df["_batch_id"] = batch_id
    df["_extracted_at"] = pd.Timestamp(extracted_at)
    for col, typ in zip(t.arrow_schema.names, t.arrow_schema.types):
        if pa.types.is_timestamp(typ) and typ.tz is None and col in df:
            df[col] = pd.to_datetime(df[col])
    return pa.Table.from_pandas(df, schema=t.arrow_schema, preserve_index=False, safe=False)


def extract_table(engine: Engine, t: SourceTable, landing: Landing, state: WatermarkStore) -> ExtractResult:
    batch_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S") + "_" + uuid.uuid4().hex[:6]

    with engine.connect() as conn:
        upper = conn.execute(text("select now()")).scalar()
    lower, upper = extraction_window(state.get(t.name), upper, t.lookback_minutes)
    load_date = upper.astimezone(timezone.utc).date().isoformat()
    extracted_at = datetime.now(timezone.utc)

    log.info("%s: window (%s, %s]", t.fqn, lower.isoformat(), upper.isoformat())

    files, rows = [], 0
    # stream_results gives a server-side cursor so a big backfill isn't pulled into memory at once
    with engine.connect().execution_options(stream_results=True) as conn:
        chunks = pd.read_sql(text(build_query(t)), conn, params={"lower": lower, "upper": upper},
                             chunksize=t.chunk_rows, coerce_float=False)
        for part, chunk in enumerate(chunks):
            if chunk.empty:
                continue
            table = to_arrow(chunk, t, batch_id, extracted_at)
            files.append(landing.write_parquet(partition_key(t, load_date, batch_id, part), table))
            rows += len(chunk)

    # advance the watermark only after every file for this table is written
    state.set(t.name, upper)
    log.info("%s: %d rows in %d file(s)", t.fqn, rows, len(files))
    return ExtractResult(t.name, batch_id, lower, upper, rows, files)
