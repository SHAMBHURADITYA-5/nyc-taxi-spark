"""Time the same query on the same files in Spark and in DuckDB.

    python -m taxi.benchmark --out data/out
"""

from __future__ import annotations

import argparse
import statistics
import time
from pathlib import Path

import duckdb

from .pipeline import session

QUERY = """
SELECT from_zone, hour(pickup) AS h, count(*) AS trips, avg(total) AS paid, sum(miles) AS miles
FROM trips WHERE speed_ok GROUP BY from_zone, hour(pickup)
"""


def timed(run, repeats: int = 5) -> list[float]:
    run()  # warm up, so neither engine is charged for a cold disk cache or JVM start
    out = []
    for _ in range(repeats):
        t = time.perf_counter()
        run()
        out.append(time.perf_counter() - t)
    return out


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--out", type=Path, required=True)
    folder = ap.parse_args().out / "labelled"

    con = duckdb.connect()
    con.execute("SET memory_limit = '3GB'")
    con.execute(f"CREATE VIEW trips AS SELECT * FROM read_parquet('{folder}/**/*.parquet')")
    rows = con.execute("SELECT count(*) FROM trips").fetchone()[0]
    duck = timed(lambda: con.execute(QUERY).fetchall())
    con.close()

    spark = session()
    spark.read.parquet(str(folder)).createOrReplaceTempView("trips")
    sp = timed(lambda: spark.sql(QUERY).collect())
    spark.stop()
    for name, t in (("DuckDB", duck), ("Spark", sp)):
        runs = [round(x, 1) for x in t]
        print(f"{name}: median {statistics.median(t):.1f}s over {rows:,} rows, runs {runs}")


if __name__ == "__main__":
    main()
