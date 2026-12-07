"""Download the taxi files the pipeline needs. About 1.7 GB for the default months.

    python -m taxi.download --raw data/raw
    python -m taxi.download --raw data/raw --first 2025-01 --last 2025-03
"""

from __future__ import annotations

import argparse
import os
import shutil
import urllib.request
from pathlib import Path

HOST = "https://d37ci6vzurychx.cloudfront.net"


def months(first: str, last: str) -> list[str]:
    """Every month from `first` to `last`, both included, as YYYY-MM."""
    y, m = map(int, first.split("-"))
    end = tuple(map(int, last.split("-")))
    if not (1 <= m <= 12 and 1 <= end[1] <= 12) or (y, m) > end:
        raise ValueError(f"not a valid range: {first} to {last}")
    out = []
    while (y, m) <= end:
        out.append(f"{y}-{m:02d}")
        y, m = (y, m + 1) if m < 12 else (y + 1, 1)
    return out


def fetch(url: str, path: Path) -> bool:
    """Download to a temporary name and rename at the end, so a broken download never counts."""
    if path.exists():
        return False
    part = path.with_name(path.name + ".part")
    try:
        with urllib.request.urlopen(url, timeout=60) as r, part.open("wb") as f:
            shutil.copyfileobj(r, f)
            expected = r.headers.get("Content-Length")
        if expected and part.stat().st_size != int(expected):
            raise OSError(f"{url} stopped early, at {part.stat().st_size} of {expected} bytes")
        os.replace(part, path)
    finally:
        part.unlink(missing_ok=True)
    return True


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--raw", type=Path, required=True)
    ap.add_argument("--first", default="2023-01")
    ap.add_argument("--last", default="2025-06")
    a = ap.parse_args()
    a.raw.mkdir(parents=True, exist_ok=True)
    wanted = ["misc/taxi_zone_lookup.csv"] + [
        f"trip-data/yellow_tripdata_{m}.parquet" for m in months(a.first, a.last)
    ]
    for w in wanted:
        name = Path(w).name
        new = fetch(f"{HOST}/{w}", a.raw / name)
        print("downloaded" if new else "already here", name, flush=True)


if __name__ == "__main__":
    main()
