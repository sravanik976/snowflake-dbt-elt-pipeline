"""
Applies a zone attribute change in the source system, e.g. the TLC
reclassifying a zone's service area. Gives the dbt snapshot (SCD2) on
taxi_zones something to track.

    python scripts/rezone.py --location-id 246 --service-zone "Boro Zone"
"""
import argparse
import sys
from pathlib import Path

from sqlalchemy import text

sys.path.insert(0, str(Path(__file__).resolve().parent))
from db import source_engine  # noqa: E402


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--location-id", type=int, required=True)
    p.add_argument("--service-zone")
    p.add_argument("--zone")
    args = p.parse_args()

    sets, params = [], {"id": args.location_id}
    if args.service_zone:
        sets.append("service_zone = :sz")
        params["sz"] = args.service_zone
    if args.zone:
        sets.append("zone = :z")
        params["z"] = args.zone
    if not sets:
        p.error("nothing to change")

    with source_engine().begin() as conn:
        n = conn.execute(
            text(f"update tlc.taxi_zones set {', '.join(sets)} where location_id = :id"), params
        ).rowcount
    print(f"updated {n} zone(s)")


if __name__ == "__main__":
    main()
