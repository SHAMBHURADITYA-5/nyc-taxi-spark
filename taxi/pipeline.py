"""Run the pipeline, one month at a time.

    python -m taxi.pipeline --raw data/raw --out data/out              # months not yet done
    python -m taxi.pipeline --raw data/raw --out data/out --redo 2025-03

Each month is independent and rewrites only its own folders, so a failed or corrected month
can be rerun without touching the others.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
import time
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from .clean import drop_repeats, label, naive_keep, standardise


def session(memory: str = "3g") -> SparkSession:
    # Otherwise Spark starts whichever python3 is first on PATH, which may be another version.
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    return (
        SparkSession.builder.master("local[*]")
        .appName("nyc-taxi")
        .config("spark.driver.memory", memory)
        .config("spark.sql.shuffle.partitions", "16")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.parquet.compression.codec", "zstd")
        .config("spark.ui.enabled", "false")
        .config("spark.log.level", "ERROR")
        .getOrCreate()
    )


class CheckFailed(RuntimeError):
    """A month's numbers don't add up, so nothing is marked as done."""


def check(c: dict[str, int]) -> None:
    """Every raw row must be accounted for, and a month can't be mostly rubbish."""
    if c["trips"] + c["quarantined"] + c["duplicates"] != c["raw"]:
        raise CheckFailed(f"rows lost or invented: {c}")
    if c["trips"] < 0.9 * c["raw"]:
        raise CheckFailed(f"more than 10% of rows rejected, look before trusting: {c}")


def summarise(trips: DataFrame) -> DataFrame:
    """One row per day, hour, zone pair and booking type: small enough for any laptop."""
    ok = F.col("speed_ok")
    return trips.groupBy(
        "month",
        F.to_date("pickup").alias("day"),
        F.hour("pickup").alias("hour"),
        "from_zone",
        "to_zone",
        "app_booked",
    ).agg(
        F.count("*").alias("trips"),
        F.sum("total").alias("paid"),
        F.sum(naive_keep().cast("int")).alias("naive_trips"),
        F.sum((F.col("toll_fee") > 0).cast("int")).alias("toll_trips"),
        F.sum(ok.cast("int")).alias("timed_trips"),
        F.sum(F.when(ok, F.col("miles"))).alias("timed_miles"),
        F.sum(F.when(ok, F.col("hours"))).alias("timed_hours"),
    )


def run_month(spark: SparkSession, raw_file: Path, out: Path, month: str) -> dict:
    started = time.perf_counter()
    raw = standardise(spark.read.parquet(str(raw_file)))
    labelled = label(drop_repeats(raw), month)

    paths = {n: f"{out}/{n}/month={month}" for n in ("labelled", "daily")}
    labelled.drop("month").write.mode("overwrite").partitionBy("reason").parquet(paths["labelled"])
    done = spark.read.parquet(paths["labelled"]).withColumn("month", F.lit(month))
    trips = done.where(F.col("reason").isNull())
    summarise(trips).drop("month").coalesce(1).write.mode("overwrite").parquet(paths["daily"])

    reasons = {r["reason"]: r["count"] for r in done.groupBy("reason").count().collect()}
    n_trips = reasons.pop(None, 0)
    n_raw = raw.count()
    n_distinct = n_trips + sum(reasons.values())
    counts = {
        "raw": n_raw,
        "trips": n_trips,
        "quarantined": sum(reasons.values()),
        "duplicates": n_raw - n_distinct,
    }
    check(counts)
    by_vendor = [
        r.asDict()
        for r in trips.groupBy("vendor", "app_booked")
        .agg(
            F.count("*").alias("trips"),
            F.sum((F.col("pickup") == F.col("dropoff")).cast("int")).alias("same_times"),
            F.sum(F.col("passengers").isNull().cast("int")).alias("no_passenger_count"),
            F.sum((F.col("fare") < 0).cast("int")).alias("negative_fare"),
        )
        .collect()
    ]
    return {
        "month": month,
        **counts,
        "reasons": dict(sorted(reasons.items())),
        "by_vendor": by_vendor,
        "seconds": round(time.perf_counter() - started, 1),
    }


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--raw", type=Path, required=True)
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--redo", nargs="*", default=[], help="months to run again, e.g. 2025-03")
    args = ap.parse_args()

    log_dir = args.out / "log"
    log_dir.mkdir(parents=True, exist_ok=True)
    spark = session()
    for file in sorted(args.raw.glob("yellow_tripdata_*.parquet")):
        month = re.search(r"(\d{4}-\d{2})", file.name).group(1)
        log = log_dir / f"{month}.json"
        if log.exists() and month not in args.redo:
            continue
        result = run_month(spark, file, args.out, month)
        log.write_text(json.dumps(result, indent=2))  # written last: its presence means "done"
        print(month, {k: result[k] for k in ("raw", "trips", "quarantined", "seconds")}, flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
