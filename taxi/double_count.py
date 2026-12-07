"""Are app-booked trips just metered trips recorded twice?

    python -m taxi.double_count --out data/out --month 2025-06

Counts app trips with a metered twin: same zones, start and end within the tolerance, distance
within 0.2 miles. Some match by luck, so the same search is repeated a week apart, where every
match must be luck. Only the excess over that can be double counting.
"""

from __future__ import annotations

import argparse
from pathlib import Path

import duckdb

WEEK = 7 * 86400

TWINS = """
SELECT count(DISTINCT a.id) FROM
  (SELECT *, floor((p + {shift}) / 600) AS slot FROM t WHERE app) a
JOIN
  (SELECT t.*, floor(p / 600) + k AS slot FROM t, (VALUES (-1), (0), (1)) v(k) WHERE NOT app) m
USING (slot, f, z)
WHERE abs(a.p + {shift} - m.p) <= {tol} AND abs(a.d + {shift} - m.d) <= {tol}
  AND abs(a.miles - m.miles) < 0.2
"""


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--month", default="2025-06")
    args = ap.parse_args()
    con = duckdb.connect()
    con.execute("SET memory_limit = '3GB'")
    con.execute(
        f"""CREATE TABLE t AS SELECT row_number() OVER () AS id, epoch(pickup) AS p,
               epoch(dropoff) AS d, from_zone AS f, to_zone AS z, miles, app_booked AS app
            FROM read_parquet('{args.out}/labelled/month={args.month}/**/*.parquet',
                              hive_partitioning = true)
            WHERE reason IS NULL AND day(pickup) BETWEEN 8 AND 22"""
    )  # days 8-22 have a full week on both sides
    apps = con.execute("SELECT count(*) FROM t WHERE app").fetchone()[0]
    for tol in (60, 180):
        real, before, after = (
            con.execute(TWINS.format(shift=s, tol=tol)).fetchone()[0] for s in (0, -WEEK, WEEK)
        )
        excess = real - (before + after) / 2
        share = f"{excess / apps:.1%} of {apps:,} app trips"
        print(f"within {tol}s: {real:,} matches, {excess:,.0f} beyond luck, {share}")


if __name__ == "__main__":
    main()
