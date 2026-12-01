"""
Download NYC TLC yellow taxi trip records and the taxi zone lookup.

    python scripts/download_tlc.py --months 2024-01 2024-02
"""
from __future__ import annotations

import argparse
from pathlib import Path

import requests

BASE = "https://d37ci6vzurychx.cloudfront.net"
ZONE_URL = f"{BASE}/misc/taxi_zone_lookup.csv"
TRIP_URL = BASE + "/trip-data/yellow_tripdata_{month}.parquet"


def fetch(url: str, dest: Path) -> None:
    if dest.exists():
        print(f"skip  {dest} (already downloaded)")
        return
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_suffix(dest.suffix + ".part")
    with requests.get(url, stream=True, timeout=60) as r:
        r.raise_for_status()
        with open(tmp, "wb") as fh:
            for chunk in r.iter_content(chunk_size=1 << 20):
                fh.write(chunk)
    tmp.rename(dest)
    print(f"saved {dest}")


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--months", nargs="+", required=True, help="YYYY-MM, one or more")
    p.add_argument("--out", default="data/tlc")
    args = p.parse_args()

    out = Path(args.out)
    fetch(ZONE_URL, out / "taxi_zone_lookup.csv")
    for m in args.months:
        fetch(TRIP_URL.format(month=m), out / f"yellow_tripdata_{m}.parquet")


if __name__ == "__main__":
    main()
