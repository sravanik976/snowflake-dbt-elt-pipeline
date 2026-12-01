"""
Simulates a day of activity on the source OLTP database.

Each call inserts one business day of trips, and optionally corrects a
handful of earlier trips (late tip adjustments, fare disputes) so that the
downstream incremental logic has real updates to deal with, not just inserts.

Real TLC data:
    python scripts/load_source.py --date 2024-01-15 --trip-file data/tlc/yellow_tripdata_2024-01.parquet

Synthetic data:
    python scripts/load_source.py --date 2024-01-15 --synthetic --trips 20000
"""
from __future__ import annotations

import argparse
import sys
from datetime import date
from pathlib import Path

import pandas as pd
from sqlalchemy import text

sys.path.insert(0, str(Path(__file__).resolve().parent))
from db import source_engine  # noqa: E402
import synthetic  # noqa: E402

TLC_RENAME = {
    "VendorID": "vendor_id",
    "tpep_pickup_datetime": "pickup_at",
    "tpep_dropoff_datetime": "dropoff_at",
    "RatecodeID": "rate_code_id",
    "PULocationID": "pu_location_id",
    "DOLocationID": "do_location_id",
    "Airport_fee": "airport_fee",
}

TRIP_COLUMNS = [
    "vendor_id", "pickup_at", "dropoff_at", "passenger_count", "trip_distance",
    "rate_code_id", "store_and_fwd_flag", "pu_location_id", "do_location_id",
    "payment_type", "fare_amount", "extra", "mta_tax", "tip_amount", "tolls_amount",
    "improvement_surcharge", "congestion_surcharge", "airport_fee", "total_amount",
]


def load_zones(engine, zone_file: str | None) -> None:
    if zone_file:
        zones = pd.read_csv(zone_file).rename(columns={
            "LocationID": "location_id", "Borough": "borough",
            "Zone": "zone", "service_zone": "service_zone",
        })
        zones = zones.fillna({"borough": "Unknown", "zone": "Unknown"})
    else:
        zones = synthetic.zones_frame()

    with engine.begin() as conn:
        existing = conn.execute(text("select count(*) from tlc.taxi_zones")).scalar()
        if existing:
            return
        zones[["location_id", "borough", "zone", "service_zone"]].to_sql(
            "taxi_zones", conn, schema="tlc", if_exists="append", index=False
        )
    print(f"loaded {len(zones)} taxi zones")


def trips_for_day(day: date, trip_file: str | None, n_trips: int) -> pd.DataFrame:
    if trip_file:
        start, end = pd.Timestamp(day), pd.Timestamp(day) + pd.Timedelta(days=1)
        df = pd.read_parquet(
            trip_file,
            filters=[("tpep_pickup_datetime", ">=", start), ("tpep_pickup_datetime", "<", end)],
        ).rename(columns=TLC_RENAME)
        df = df.reindex(columns=TRIP_COLUMNS)
    else:
        df = synthetic.generate_day(day, n_trips)
    return df


def apply_corrections(conn, day: date, pct: float) -> int:
    """Late adjustments to trips from the previous few days."""
    if pct <= 0:
        return 0
    result = conn.execute(
        text("""
            update tlc.trips t
               set tip_amount   = round((t.fare_amount * 0.20)::numeric, 2),
                   total_amount = t.total_amount - t.tip_amount + round((t.fare_amount * 0.20)::numeric, 2)
             where t.trip_id in (
                   select trip_id from tlc.trips
                    where pickup_at >= cast(:day as date) - 3
                      and pickup_at <  cast(:day as date)
                      and payment_type = 1
                    order by random()
                    limit (select greatest(1, (count(*) * :pct)::int)
                             from tlc.trips
                            where pickup_at >= cast(:day as date) - 3
                              and pickup_at <  cast(:day as date))
             )
        """),
        {"day": day.isoformat(), "pct": pct},
    )
    return result.rowcount


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--date", required=True, type=date.fromisoformat)
    p.add_argument("--trip-file", help="TLC monthly parquet file")
    p.add_argument("--zone-file", help="taxi_zone_lookup.csv")
    p.add_argument("--synthetic", action="store_true")
    p.add_argument("--trips", type=int, default=20000, help="trips per day (synthetic only)")
    p.add_argument("--correct-pct", type=float, default=0.002,
                   help="fraction of the previous 3 days' trips to correct")
    args = p.parse_args()

    if not args.synthetic and not args.trip_file:
        p.error("pass --trip-file or --synthetic")

    engine = source_engine()
    load_zones(engine, args.zone_file)

    df = trips_for_day(args.date, args.trip_file, args.trips)
    with engine.begin() as conn:
        already = conn.execute(
            text("select count(*) from tlc.trips where pickup_at::date = :d"), {"d": args.date}
        ).scalar()
        if already:
            print(f"{args.date}: {already} trips already present, skipping insert")
        else:
            df.to_sql("trips", conn, schema="tlc", if_exists="append", index=False,
                      method="multi", chunksize=5000)
            print(f"{args.date}: inserted {len(df)} trips")
        n = apply_corrections(conn, args.date, args.correct_pct)
        if n:
            print(f"{args.date}: corrected {n} earlier trips")


if __name__ == "__main__":
    main()
