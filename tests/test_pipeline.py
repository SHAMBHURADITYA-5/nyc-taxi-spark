from datetime import datetime as dt

import pytest
from pyspark.sql import functions as F

from taxi.clean import label, naive_keep, standardise
from taxi.pipeline import CheckFailed, check, run_month, session

BASE = {
    "VendorID": 2,
    "tpep_pickup_datetime": dt(2025, 6, 2, 9, 0),
    "tpep_dropoff_datetime": dt(2025, 6, 2, 9, 15),
    "passenger_count": 1,
    "trip_distance": 2.0,
    "PULocationID": 161,
    "DOLocationID": 237,
    "payment_type": 1,
    "fare_amount": 14.0,
    "total_amount": 20.0,
    "cbd_congestion_fee": 0.75,
}
SCHEMA = (
    "VendorID int, tpep_pickup_datetime timestamp_ntz, tpep_dropoff_datetime timestamp_ntz, "
    "passenger_count long, trip_distance double, PULocationID int, DOLocationID int, "
    "payment_type long, fare_amount double, total_amount double, cbd_congestion_fee double"
)


@pytest.fixture(scope="session")
def spark():
    s = session("1g")
    yield s
    s.stop()


def raw(spark, *changes):
    rows = [tuple({**BASE, **c}.values()) for c in changes]
    return spark.createDataFrame(rows, SCHEMA)


def one(spark, **change):
    return label(standardise(raw(spark, change)), "2025-06").first()


def test_ordinary_trip_is_kept(spark):
    row = one(spark)
    assert row["reason"] is None and row["speed_ok"] and not row["app_booked"]


def test_app_trip_with_blank_fields_is_kept(spark):
    row = one(spark, payment_type=0, passenger_count=None)
    assert row["reason"] is None and row["app_booked"]


def test_app_trip_with_negative_fare_line_is_kept_if_the_rider_paid(spark):
    assert one(spark, payment_type=0, fare_amount=-4.75, total_amount=5.16)["reason"] is None
    assert one(spark, payment_type=0, fare_amount=-4.75, total_amount=0.0)["reason"] == "no_charge"


def test_identical_times_keep_the_trip_but_not_its_speed(spark):
    row = one(spark, VendorID=7, tpep_dropoff_datetime=BASE["tpep_pickup_datetime"])
    assert row["reason"] is None and not row["speed_ok"]


@pytest.mark.parametrize(
    ("change", "reason"),
    [
        ({"tpep_pickup_datetime": dt(2009, 1, 1)}, "wrong_month"),
        ({"fare_amount": 0.0}, "no_charge"),
        ({"fare_amount": None}, None),
        ({"trip_distance": 90_000.0}, "impossible_distance"),
        ({"total_amount": None}, "missing_basics"),
    ],
)
def test_reasons(spark, change, reason):
    assert one(spark, **change)["reason"] == reason


@pytest.mark.parametrize(
    "change",
    [
        {"tpep_dropoff_datetime": dt(2025, 6, 2, 8, 0)},  # ends before it starts
        {"tpep_dropoff_datetime": dt(2025, 6, 3, 8, 59)},  # meter left on overnight
        {"trip_distance": 60.0},  # 240 mph
        {"trip_distance": 0.0},
    ],
)
def test_bad_timing_never_reaches_the_speed_numbers(spark, change):
    row = one(spark, **change)
    assert row["reason"] is None and not row["speed_ok"]


def test_refund_removes_both_halves_and_leaves_other_trips_alone(spark):
    refund = {"fare_amount": -14.0, "total_amount": -20.0, "payment_type": 4}
    other = {"tpep_pickup_datetime": dt(2025, 6, 2, 9, 1)}
    rows = label(standardise(raw(spark, {}, refund, other)), "2025-06").collect()
    assert sorted(str(r["reason"]) for r in rows) == ["None", "refund_pair", "refund_pair"]


def test_old_files_without_the_toll_column_still_load(spark):
    df = standardise(raw(spark, {}).drop("cbd_congestion_fee"))
    assert df.first()["toll_fee"] is None
    with pytest.raises(ValueError, match="fare_amount"):
        standardise(raw(spark, {}).drop("fare_amount"))


def test_naive_rules_lose_real_app_trips(spark):
    df = standardise(raw(spark, {}, {"payment_type": 0, "passenger_count": None}))
    assert df.where(naive_keep()).count() == 1


def test_month_run_accounts_for_every_row_and_can_be_repeated(spark, tmp_path):
    src = tmp_path / "in.parquet"
    varied = [{"tpep_pickup_datetime": dt(2025, 6, 2, 9, 0, s)} for s in range(40)]
    bad = {"fare_amount": 0.0}
    raw(spark, *varied, varied[0], bad).write.parquet(str(src))
    first = run_month(spark, src, tmp_path / "out", "2025-06")
    again = run_month(spark, src, tmp_path / "out", "2025-06")
    for r in (first, again):
        assert (r["raw"], r["trips"], r["quarantined"], r["duplicates"]) == (42, 40, 1, 1)
    daily = spark.read.parquet(str(tmp_path / "out" / "daily"))
    assert daily.agg(F.sum("trips")).first()[0] == 40


def test_checks_stop_bad_months():
    with pytest.raises(CheckFailed, match="lost"):
        check({"raw": 10, "trips": 9, "quarantined": 0, "duplicates": 0})
    with pytest.raises(CheckFailed, match="10%"):
        check({"raw": 10, "trips": 5, "quarantined": 5, "duplicates": 0})
