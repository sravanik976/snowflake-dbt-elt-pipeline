from datetime import datetime, timedelta, timezone

import pandas as pd
import pyarrow.parquet as pq

from extract.extractor import EPOCH, build_query, extraction_window, partition_key, to_arrow
from extract.storage import Landing, WatermarkStore
from extract.tables import TABLES


def test_first_run_reads_from_epoch():
    upper = datetime(2024, 1, 2, tzinfo=timezone.utc)
    assert extraction_window(None, upper, 10) == (EPOCH, upper)


def test_window_applies_lookback():
    prev = datetime(2024, 1, 2, 6, 0, tzinfo=timezone.utc)
    upper = datetime(2024, 1, 3, 6, 0, tzinfo=timezone.utc)
    lower, up = extraction_window(prev, upper, 10)
    assert lower == prev - timedelta(minutes=10)
    assert up == upper


def test_query_is_bounded_and_ordered():
    sql = build_query(TABLES["trips"])
    assert "updated_at > :lower and updated_at <= :upper" in sql
    assert sql.endswith("order by updated_at, trip_id")


def test_partition_key_layout():
    key = partition_key(TABLES["trips"], "2024-01-15", "b1", 3)
    assert key == "tlc/trips/load_date=2024-01-15/trips_b1_0003.parquet"


def test_watermark_roundtrip(tmp_path):
    store = WatermarkStore(str(tmp_path / "state" / "wm.json"))
    assert store.get("trips") is None
    ts = datetime(2024, 1, 15, 3, 0, tzinfo=timezone.utc)
    store.set("trips", ts)
    store.set("taxi_zones", ts + timedelta(hours=1))
    assert store.get("trips") == ts
    assert store.get("taxi_zones") == ts + timedelta(hours=1)


def test_zone_frame_converts_to_landing_schema(tmp_path):
    t = TABLES["taxi_zones"]
    df = pd.DataFrame({
        "location_id": [132, 138],
        "borough": ["Queens", "Queens"],
        "zone": ["JFK Airport", "LaGuardia Airport"],
        "service_zone": ["Airports", "Airports"],
        "created_at": pd.to_datetime(["2024-01-01T00:00:00Z"] * 2),
        "updated_at": pd.to_datetime(["2024-01-01T00:00:00Z"] * 2),
    })
    table = to_arrow(df, t, "b1", datetime.now(timezone.utc))
    assert table.schema.equals(t.arrow_schema)

    uri = Landing(str(tmp_path)).write_parquet("x/zones.parquet", table)
    assert pq.read_table(uri).num_rows == 2
