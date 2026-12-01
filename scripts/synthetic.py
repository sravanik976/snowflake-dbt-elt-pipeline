"""
Synthetic yellow-taxi trips with the same column layout as the TLC trip
record files. Used for local runs and CI so the pipeline can be exercised
without pulling multi-hundred-MB monthly files.

The zone list is a subset of the official taxi_zone_lookup.csv. When the
real lookup file is loaded (scripts/download_tlc.py) the full 265 zones
are used instead.
"""
from __future__ import annotations

from datetime import date, timedelta

import numpy as np
import pandas as pd

ZONES = [
    (1, "EWR", "Newark Airport", "EWR"),
    (4, "Manhattan", "Alphabet City", "Yellow Zone"),
    (7, "Queens", "Astoria", "Boro Zone"),
    (13, "Manhattan", "Battery Park City", "Yellow Zone"),
    (43, "Manhattan", "Central Park", "Yellow Zone"),
    (48, "Manhattan", "Clinton East", "Yellow Zone"),
    (68, "Manhattan", "East Chelsea", "Yellow Zone"),
    (79, "Manhattan", "East Village", "Yellow Zone"),
    (87, "Manhattan", "Financial District North", "Yellow Zone"),
    (90, "Manhattan", "Flatiron", "Yellow Zone"),
    (100, "Manhattan", "Garment District", "Yellow Zone"),
    (107, "Manhattan", "Gramercy", "Yellow Zone"),
    (113, "Manhattan", "Greenwich Village North", "Yellow Zone"),
    (132, "Queens", "JFK Airport", "Airports"),
    (138, "Queens", "LaGuardia Airport", "Airports"),
    (140, "Manhattan", "Lenox Hill East", "Yellow Zone"),
    (141, "Manhattan", "Lenox Hill West", "Yellow Zone"),
    (142, "Manhattan", "Lincoln Square East", "Yellow Zone"),
    (161, "Manhattan", "Midtown Center", "Yellow Zone"),
    (162, "Manhattan", "Midtown East", "Yellow Zone"),
    (163, "Manhattan", "Midtown North", "Yellow Zone"),
    (164, "Manhattan", "Midtown South", "Yellow Zone"),
    (170, "Manhattan", "Murray Hill", "Yellow Zone"),
    (181, "Brooklyn", "Park Slope", "Boro Zone"),
    (186, "Manhattan", "Penn Station/Madison Sq West", "Yellow Zone"),
    (230, "Manhattan", "Times Sq/Theatre District", "Yellow Zone"),
    (234, "Manhattan", "Union Sq", "Yellow Zone"),
    (236, "Manhattan", "Upper East Side North", "Yellow Zone"),
    (237, "Manhattan", "Upper East Side South", "Yellow Zone"),
    (238, "Manhattan", "Upper West Side North", "Yellow Zone"),
    (239, "Manhattan", "Upper West Side South", "Yellow Zone"),
    (246, "Manhattan", "West Chelsea/Hudson Yards", "Yellow Zone"),
    (249, "Manhattan", "West Village", "Yellow Zone"),
    (255, "Brooklyn", "Williamsburg (North Side)", "Boro Zone"),
    (264, "Unknown", "NV", "N/A"),
    (265, "N/A", "Outside of NYC", "N/A"),
]

AIRPORTS = {1, 132, 138}

# rough hourly demand curve for weekday yellow cab pickups (relative weights)
HOURLY_WEIGHTS = np.array([
    3.0, 2.0, 1.4, 1.0, 0.9, 1.1, 2.4, 4.0, 5.0, 5.0, 4.8, 5.0,
    5.3, 5.3, 5.7, 5.9, 5.8, 6.3, 7.0, 6.8, 6.0, 5.8, 5.5, 4.4,
])


def zones_frame() -> pd.DataFrame:
    return pd.DataFrame(ZONES, columns=["location_id", "borough", "zone", "service_zone"])


def generate_day(day: date, n_trips: int, seed: int | None = None) -> pd.DataFrame:
    rng = np.random.default_rng(seed if seed is not None else day.toordinal())

    zone_ids = np.array([z[0] for z in ZONES if z[0] not in (264, 265)])
    # Manhattan-heavy pickup distribution, like the real data
    weights = np.array([0.4 if z in AIRPORTS else (0.5 if z in (7, 181, 255) else 1.0) for z in zone_ids])
    weights /= weights.sum()

    hours = rng.choice(24, size=n_trips, p=HOURLY_WEIGHTS / HOURLY_WEIGHTS.sum())
    seconds = rng.integers(0, 3600, size=n_trips)
    pickup = pd.to_datetime(day) + pd.to_timedelta(hours * 3600 + seconds, unit="s")

    pu = rng.choice(zone_ids, size=n_trips, p=weights)
    do = rng.choice(zone_ids, size=n_trips, p=weights)
    is_airport = np.isin(pu, list(AIRPORTS)) | np.isin(do, list(AIRPORTS))

    distance = np.where(
        is_airport,
        rng.gamma(shape=6.0, scale=2.8, size=n_trips),
        rng.gamma(shape=1.8, scale=1.1, size=n_trips),
    ).round(2)

    # ~11 mph average in the core, faster to the airports
    mph = np.where(is_airport, rng.normal(19, 5, n_trips), rng.normal(11, 3, n_trips)).clip(3, 45)
    duration_s = (distance / mph * 3600 + rng.integers(60, 300, n_trips)).astype(int)
    dropoff = pickup + pd.to_timedelta(duration_s, unit="s")

    rate_code = np.where(np.isin(pu, [132]) & np.isin(do, [161, 162, 163, 164, 230, 186]), 2, 1)
    fare = np.where(rate_code == 2, 70.0, 3.0 + distance * 3.5 + duration_s / 60 * 0.70).round(2)

    payment = rng.choice([1, 2, 3, 4], size=n_trips, p=[0.78, 0.18, 0.02, 0.02])
    tip = np.where(payment == 1, (fare * rng.choice([0.15, 0.18, 0.2, 0.25, 0.0], n_trips)).round(2), 0.0)
    tolls = np.where(is_airport & (rng.random(n_trips) < 0.35), 6.94, 0.0)
    extra = np.where((hours >= 16) & (hours < 20), 2.5, np.where((hours >= 20) | (hours < 6), 1.0, 0.0))
    mta_tax = np.full(n_trips, 0.5)
    improvement = np.full(n_trips, 1.0)
    congestion = np.where(np.isin(do, [z for z in zone_ids if z not in AIRPORTS and z not in (7, 181, 255)]), 2.5, 0.0)
    airport_fee = np.where(np.isin(pu, [132, 138]), 1.75, 0.0)
    total = (fare + extra + mta_tax + tip + tolls + improvement + congestion + airport_fee).round(2)

    df = pd.DataFrame({
        "vendor_id": rng.choice([1, 2], size=n_trips, p=[0.27, 0.73]),
        "pickup_at": pickup,
        "dropoff_at": dropoff,
        "passenger_count": rng.choice([1, 2, 3, 4, 5, 6], size=n_trips, p=[0.74, 0.15, 0.04, 0.02, 0.03, 0.02]),
        "trip_distance": distance,
        "rate_code_id": rate_code,
        "store_and_fwd_flag": np.where(rng.random(n_trips) < 0.005, "Y", "N"),
        "pu_location_id": pu,
        "do_location_id": do,
        "payment_type": payment,
        "fare_amount": fare,
        "extra": extra,
        "mta_tax": mta_tax,
        "tip_amount": tip,
        "tolls_amount": tolls,
        "improvement_surcharge": improvement,
        "congestion_surcharge": congestion,
        "airport_fee": airport_fee,
        "total_amount": total,
    })

    # A small share of dirty records, because the real feed has them too.
    dirty = rng.random(n_trips) < 0.01
    df.loc[dirty, "passenger_count"] = 0
    neg = rng.random(n_trips) < 0.002
    df.loc[neg, ["fare_amount", "total_amount"]] *= -1  # voided/refunded rides show up negative

    return df.sort_values("pickup_at").reset_index(drop=True)


def date_range(start: date, days: int):
    for i in range(days):
        yield start + timedelta(days=i)


if __name__ == "__main__":
    print(generate_day(date(2024, 1, 1), 5).T)
