"""Source tables the extractor knows about, and the Parquet schema each one lands as."""
from dataclasses import dataclass, field

import pyarrow as pa

money = pa.decimal128(10, 2)


@dataclass(frozen=True)
class SourceTable:
    name: str
    schema: str
    primary_key: str
    cursor_column: str
    arrow_schema: pa.Schema
    lookback_minutes: int = 10
    chunk_rows: int = 100_000
    columns: list[str] = field(default_factory=list)

    @property
    def fqn(self) -> str:
        return f"{self.schema}.{self.name}"


_trip_fields = [
    ("trip_id", pa.int64()),
    ("vendor_id", pa.int16()),
    ("pickup_at", pa.timestamp("us")),
    ("dropoff_at", pa.timestamp("us")),
    ("passenger_count", pa.int16()),
    ("trip_distance", pa.decimal128(9, 2)),
    ("rate_code_id", pa.int16()),
    ("store_and_fwd_flag", pa.string()),
    ("pu_location_id", pa.int32()),
    ("do_location_id", pa.int32()),
    ("payment_type", pa.int16()),
    ("fare_amount", money),
    ("extra", money),
    ("mta_tax", money),
    ("tip_amount", money),
    ("tolls_amount", money),
    ("improvement_surcharge", money),
    ("congestion_surcharge", money),
    ("airport_fee", money),
    ("total_amount", money),
    ("created_at", pa.timestamp("us", tz="UTC")),
    ("updated_at", pa.timestamp("us", tz="UTC")),
]

_zone_fields = [
    ("location_id", pa.int32()),
    ("borough", pa.string()),
    ("zone", pa.string()),
    ("service_zone", pa.string()),
    ("created_at", pa.timestamp("us", tz="UTC")),
    ("updated_at", pa.timestamp("us", tz="UTC")),
]

_audit_fields = [
    ("_batch_id", pa.string()),
    ("_extracted_at", pa.timestamp("us", tz="UTC")),
]

TABLES = {
    "trips": SourceTable(
        name="trips",
        schema="tlc",
        primary_key="trip_id",
        cursor_column="updated_at",
        arrow_schema=pa.schema(_trip_fields + _audit_fields),
        columns=[f[0] for f in _trip_fields],
    ),
    "taxi_zones": SourceTable(
        name="taxi_zones",
        schema="tlc",
        primary_key="location_id",
        cursor_column="updated_at",
        arrow_schema=pa.schema(_zone_fields + _audit_fields),
        columns=[f[0] for f in _zone_fields],
        lookback_minutes=0,
    ),
}
