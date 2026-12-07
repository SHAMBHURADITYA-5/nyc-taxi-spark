"""The cleaning rules. Every raw row ends up in exactly one of three places.

    trips       a real trip
    quarantine  not a trip, with the reason recorded
    duplicates  a repeat of a row already kept (counted, not stored)

A trip can be real and still have useless timestamps, so "is it a trip?" (`reason`) and
"can its speed be trusted?" (`speed_ok`) are separate questions.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

# The monthly files disagree on integer width and on the spelling of some columns, so a
# plain spark.read of the whole folder fails. Reading one month at a time and casting fixes it.
COLUMNS = {
    "VendorID": ("vendor", "int"),
    "tpep_pickup_datetime": ("pickup", "timestamp_ntz"),
    "tpep_dropoff_datetime": ("dropoff", "timestamp_ntz"),
    "passenger_count": ("passengers", "int"),
    "trip_distance": ("miles", "double"),
    "PULocationID": ("from_zone", "int"),
    "DOLocationID": ("to_zone", "int"),
    "payment_type": ("payment_type", "int"),
    "fare_amount": ("fare", "double"),
    "total_amount": ("total", "double"),
    "cbd_congestion_fee": ("toll_fee", "double"),
}
APP_BOOKED = 0  # payment_type 0: "flex fare", a price agreed in an app before the trip
MAX_HOURS, MAX_MILES, MAX_MPH = 6, 100, 80


def standardise(raw: DataFrame) -> DataFrame:
    """Same names and types for every month. A column the month lacks becomes null."""
    have = {c.lower(): c for c in raw.columns}
    missing = [c for c in COLUMNS if c.lower() not in have and c != "cbd_congestion_fee"]
    if missing:
        raise ValueError(f"file is missing expected columns: {missing}")
    return raw.select(
        *[
            (F.col(have[src.lower()]) if src.lower() in have else F.lit(None)).cast(t).alias(name)
            for src, (name, t) in COLUMNS.items()
        ]
    )


def drop_repeats(df: DataFrame) -> DataFrame:
    return df.dropDuplicates()


def label(df: DataFrame, month: str) -> DataFrame:
    """Add `reason` (null for a real trip), `app_booked` and `speed_ok`."""
    app = F.coalesce(F.col("payment_type") == APP_BOOKED, F.lit(False))
    hours = (F.unix_timestamp(F.col("dropoff").cast("timestamp"))
             - F.unix_timestamp(F.col("pickup").cast("timestamp"))) / 3600.0

    # A metered refund is stored as a negative copy of the trip it cancels. Drop both halves.
    same_trip = Window.partitionBy("vendor", "pickup", "dropoff", "from_zone", "to_zone", "app_booked")
    df = df.withColumn("app_booked", app).withColumn("hours", hours)
    df = df.withColumn("has_negative", F.max((F.col("fare") < 0).cast("int")).over(same_trip) == 1)

    metered = ~F.col("app_booked")
    reason = (
        F.when(F.col("pickup").isNull() | F.col("total").isNull(), "missing_basics")
        .when(F.date_format("pickup", "yyyy-MM") != month, "wrong_month")
        .when(metered & F.col("has_negative"), "refund_pair")
        .when(metered & ~(F.col("fare") > 0), "no_charge")
        # App trips can carry a negative fare line and still be paid for, so judge the total.
        .when(F.col("app_booked") & ~(F.col("total") > 0), "no_charge")
        .when((F.col("miles") < 0) | (F.col("miles") > MAX_MILES), "impossible_distance")
    )
    speed = F.try_divide("miles", "hours")  # some vendors log identical times
    speed_ok = (
        (F.col("hours") > 1 / 60) & (F.col("hours") < MAX_HOURS) & (F.col("miles") > 0)
        & (speed > 0.5) & (speed < MAX_MPH)
    )
    return (
        df.withColumn("reason", reason)
        .withColumn("speed_ok", F.coalesce(speed_ok, F.lit(False)))
        .withColumn("month", F.lit(month))
        .drop("has_negative")
    )


def naive_keep() -> F.Column:
    """What a routine script would keep: no blanks, positive fare, dropoff after pickup."""
    return (
        F.col("passengers").isNotNull()
        & (F.col("fare") > 0)
        & (F.col("dropoff") > F.col("pickup"))
        & (F.col("miles") > 0)
    )
