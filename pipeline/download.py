"""Downloads one month of NYC yellow taxi trips and the zone lookup (public, no account needed)."""

import argparse
import urllib.request
from pathlib import Path

BASE = "https://d37ci6vzurychx.cloudfront.net"


def fetch(url: str, target: Path) -> None:
    """Skips files that are already there; a broken download never leaves a half file behind."""
    if target.exists():
        print(f"exists  {target}")
        return
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_suffix(target.suffix + ".part")
    urllib.request.urlretrieve(url, tmp)
    tmp.replace(target)
    print(f"fetched {target} ({target.stat().st_size / 1e6:.1f} MB)")


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--month", default="2024-01")
    p.add_argument("--output", default="data/raw", type=Path)
    a = p.parse_args()
    fetch(f"{BASE}/trip-data/yellow_tripdata_{a.month}.parquet", a.output / f"trips_{a.month}.parquet")
    fetch(f"{BASE}/misc/taxi_zone_lookup.csv", a.output / "zones.csv")
