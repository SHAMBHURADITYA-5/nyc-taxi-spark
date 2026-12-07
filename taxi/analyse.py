"""Answer two questions from the summary tables and draw the charts.

    python -m taxi.analyse --out data/out --zones data/raw/taxi_zone_lookup.csv

1. Did yellow taxi use grow between the first half of 2024 and the first half of 2025?
2. Did taxis get faster inside the Manhattan toll zone after the toll began on 5 January 2025?
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd

TOLL_SHARE = 0.85  # a zone is tolled if at least this share of its metered pickups paid the fee


def half_year(con: duckdb.DuckDBPyConnection) -> dict:
    rows = con.execute(
        """SELECT month[:4] AS year, sum(trips)::BIGINT AS all_trips,
                  sum(trips) FILTER (app_booked)::BIGINT AS app,
                  sum(trips) FILTER (NOT app_booked)::BIGINT AS metered,
                  sum(naive_trips)::BIGINT AS naive
           FROM daily WHERE month[6:]::INT <= 6 AND month >= '2024'
           GROUP BY 1 ORDER BY 1"""
    ).df()
    out = rows.set_index("year").T.to_dict("index")
    for r in out.values():
        r["change"] = r["2025"] / r["2024"] - 1
    return out


def monthly(con: duckdb.DuckDBPyConnection) -> pd.DataFrame:
    return con.execute(
        """SELECT month, sum(trips)::BIGINT AS all_trips, sum(naive_trips)::BIGINT AS naive,
                  sum(trips) FILTER (app_booked)::BIGINT AS app
           FROM daily GROUP BY 1 ORDER BY 1"""
    ).df()


def toll_zones(con: duckdb.DuckDBPyConnection) -> list[int]:
    """Find the toll zone from the fees riders paid, so no hand-typed zone list is needed."""
    return [
        r[0]
        for r in con.execute(
            """SELECT from_zone FROM daily WHERE month >= '2025-02' AND NOT app_booked
               GROUP BY 1 HAVING sum(trips) > 300 AND sum(toll_trips) / sum(trips) >= ?
               ORDER BY 1""",
            [TOLL_SHARE],
        ).fetchall()
    ]


def weekly_speed(con, zones: list[int], upper: list[int], *, metered_only: bool) -> pd.DataFrame:
    """Miles and hours per week, on weekdays 5am-9pm (the toll's peak hours), February to June."""
    return con.execute(
        f"""SELECT year(day) AS year, week(day) AS week,
                   CASE WHEN list_contains($zones, from_zone) THEN 'toll' ELSE 'upper' END AS area,
                   sum(timed_miles) AS miles, sum(timed_hours) AS hours, sum(timed_trips) AS trips
            FROM daily
            WHERE isodow(day) <= 5 AND hour BETWEEN 5 AND 20 AND month[6:]::INT BETWEEN 2 AND 6
              AND ((list_contains($zones, from_zone) AND list_contains($zones, to_zone))
                OR (list_contains($upper, from_zone) AND list_contains($upper, to_zone)))
              {"AND NOT app_booked" if metered_only else ""}
            GROUP BY ALL""",
        {"zones": zones, "upper": upper},
    ).df()


def speed_change(weeks: pd.DataFrame, before: int, after: int, rounds: int = 2000) -> dict:
    """Change in speed in the toll zone, minus the change above it, with a 95% interval.

    Whole weeks are resampled because trips in the same week share weather, events and traffic.
    """
    w = weeks[weeks["year"].isin([before, after])]
    cube = {
        (y, a): g[["miles", "hours"]].to_numpy()
        for (y, a), g in w.sort_values("week").groupby(["year", "area"])
    }

    def effect(pick: dict[int, np.ndarray]) -> tuple[float, float, float]:
        mph = {}
        for (y, a), v in cube.items():
            miles, hours = v[pick[y]].sum(axis=0)
            mph[y, a] = miles / hours
        toll = mph[after, "toll"] / mph[before, "toll"] - 1
        upper = mph[after, "upper"] / mph[before, "upper"] - 1
        return toll, upper, toll - upper

    n = {y: len(cube[y, "toll"]) for y in (before, after)}
    rng = np.random.default_rng(3)
    draws = [effect({y: rng.integers(0, k, k) for y, k in n.items()})[2] for _ in range(rounds)]
    toll, upper, gap = effect({y: np.arange(k) for y, k in n.items()})
    low, high = np.percentile(draws, [2.5, 97.5])
    total = w.groupby(["year", "area"])[["miles", "hours"]].sum()
    return {
        "toll_zone": toll,
        "upper_manhattan": upper,
        "difference": gap,
        "low": float(low),
        "high": float(high),
        "mph": {f"{y} {a}": float(r.miles / r.hours) for (y, a), r in total.iterrows()},
    }


def charts(months: pd.DataFrame, speed: dict, out: Path) -> None:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.dates as mdates
    import matplotlib.pyplot as plt

    plt.rcParams.update({"font.size": 11, "axes.spines.top": False, "axes.spines.right": False})
    blue, orange, grey = "#2563a8", "#c8611a", "#8a8f98"

    fig, ax = plt.subplots(figsize=(8, 4.2))
    x = pd.to_datetime(months["month"])
    for col, color, name in [
        ("all_trips", blue, "All real trips"),
        ("naive", orange, "After routine cleaning"),
    ]:
        y = months[col] / 1e6
        ax.plot(x, y, color=color, lw=2)
        ax.text(x.iloc[-1] + pd.Timedelta(days=12), y.iloc[-1], name, color=color, va="center")
    ax.set(ylim=(0, 4.8), ylabel="Trips per month (millions)", xlim=(x.iloc[0], x.iloc[-1]))
    ax.xaxis.set_major_locator(mdates.MonthLocator(bymonth=(1, 7)))
    ax.xaxis.set_major_formatter(mdates.DateFormatter("%b %Y"))
    ax.set_title("Routine cleaning hides the growth in taxi trips", loc="left", fontsize=12)
    fig.savefig(out / "trips_per_month.png", dpi=160, bbox_inches="tight")

    fig, ax = plt.subplots(figsize=(8, 2.6))
    labels = {"placebo": "2023 to 2024 (no toll yet)", "toll": "2024 to 2025 (toll began)"}
    for i, key in enumerate(labels):
        s = speed[key]
        color = orange if key == "toll" else grey
        ax.plot([s["low"] * 100, s["high"] * 100], [i, i], color=color, lw=3)
        ax.plot(s["difference"] * 100, i, "o", color=color, ms=9)
        ax.text(s["difference"] * 100, i - 0.2, f"{s['difference'] * 100:+.1f} points", ha="center")
    ax.axvline(0, color="black", lw=0.8)
    ax.set(yticks=range(2), yticklabels=labels.values(), ylim=(1.5, -0.6))
    ax.set_xlabel("Speed change inside the toll zone minus the change above it")
    ax.set_title("Taxi speed, weekday peak hours, 95% interval", loc="left", fontsize=12)
    fig.savefig(out / "toll_effect.png", dpi=160, bbox_inches="tight")


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--out", type=Path, required=True, help="the pipeline's output folder")
    ap.add_argument("--zones", type=Path, required=True, help="taxi_zone_lookup.csv")
    ap.add_argument("--reports", type=Path, default=Path("reports"))
    args = ap.parse_args()
    args.reports.mkdir(exist_ok=True)

    con = duckdb.connect()
    con.execute("SET memory_limit = '2GB'")
    con.execute(
        "CREATE VIEW daily AS SELECT * FROM "
        f"read_parquet('{args.out}/daily/*/*.parquet', hive_partitioning = true)"
    )
    zones = toll_zones(con)
    lookup = pd.read_csv(args.zones)
    manhattan = set(lookup.loc[lookup["Borough"] == "Manhattan", "LocationID"])
    upper = sorted(int(z) for z in manhattan - set(zones))

    speed = {}
    for name, metered in (("metered", True), ("all", False)):
        weeks = weekly_speed(con, zones, upper, metered_only=metered)
        speed[name] = {
            "toll": speed_change(weeks, 2024, 2025),
            "placebo": speed_change(weeks, 2023, 2024),
        }

    logs = [json.loads(p.read_text()) for p in sorted((args.out / "log").glob("*.json"))]
    total = {k: sum(r[k] for r in logs) for k in ("raw", "trips", "quarantined", "duplicates")}
    reasons = pd.DataFrame([r["reasons"] for r in logs]).sum().astype(int).to_dict()
    months = monthly(con)
    result = {
        "rows": total,
        "reasons": reasons,
        "months": len(logs),
        "seconds": round(sum(r["seconds"] for r in logs)),
        "first_half": half_year(con),
        "toll_zones": zones,
        "speed": speed,
        "last_month_by_vendor": logs[-1]["by_vendor"],
    }
    (args.reports / "results.json").write_text(json.dumps(result, indent=2))
    charts(months, speed["metered"], args.reports)
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
