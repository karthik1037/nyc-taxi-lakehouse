from datetime import date

from pyspark.sql import functions as F

from src import config, gold, silver

SCHEMA = ("VendorID int, tpep_pickup_datetime string, tpep_dropoff_datetime string, passenger_count int, "
          "trip_distance double, PULocationID int, DOLocationID int, payment_type int, fare_amount double, "
          "tip_amount double, total_amount double, source_file string")


def row(pickup="2024-01-05 10:00:00", dropoff="2024-01-05 10:20:00", passengers=1, miles=3.0,
        pu=161, do=237, fare=15.0, tip=3.0, total=20.0, vendor=1):
    return (vendor, pickup, dropoff, passengers, miles, pu, do, 1, fare, tip, total, "t.parquet")


def frame(spark, rows):
    """Timestamps are built inside Spark (session time zone UTC) so tests do not depend on the machine's time zone."""
    df = spark.createDataFrame(rows, SCHEMA)
    for c in ("tpep_pickup_datetime", "tpep_dropoff_datetime"):
        df = df.withColumn(c, F.to_timestamp(c))
    return df


def reasons(spark, rows):
    conformed = silver.conform(frame(spark, rows))
    _, rejected = silver.split_valid_rejected(conformed, "2024-01-01", "2024-01-31")
    return [r["reject_reason"] for r in rejected.collect()]


def test_valid_trip_passes(spark):
    assert reasons(spark, [row()]) == []


def test_each_rule_rejects_with_its_reason(spark):
    cases = {
        "non_positive_distance": row(miles=0.0),
        "non_positive_fare": row(fare=-5.0),
        "invalid_passenger_count": row(passengers=0),
        "non_positive_duration": row(dropoff="2024-01-05 09:59:00"),
        "duration_too_long": row(dropoff="2024-01-06 10:01:00"),
        "distance_too_long": row(miles=250.0),
        "fare_too_high": row(fare=5000.0),
        "pickup_outside_file_month": row(pickup="2002-12-31 23:00:00", dropoff="2003-01-01 00:10:00"),
        "missing_zone": row(pu=None),
    }
    for expected, bad in cases.items():
        assert reasons(spark, [bad]) == [expected], expected


def test_null_passenger_count_is_allowed(spark):
    assert reasons(spark, [row(passengers=None)]) == []


def test_deduplicate_keeps_one_row_per_trip(spark):
    conformed = silver.conform(frame(spark, [row(), row(), row(total=25.0)]))
    assert silver.deduplicate(conformed).count() == 2


def test_counts_reconcile_across_valid_rejected_and_duplicates(spark):
    rows = [row(), row(), row(miles=0.0), row(fare=-1.0), row(total=30.0)]
    conformed = silver.conform(frame(spark, rows))
    valid, rejected = silver.split_valid_rejected(conformed, "2024-01-01", "2024-01-31")
    clean = silver.deduplicate(valid)
    assert conformed.count() == rejected.count() + (valid.count() - clean.count()) + clean.count()
    assert (rejected.count(), clean.count()) == (2, 2)


def test_derived_columns(spark):
    out = silver.conform(frame(spark, [row()])).first()
    assert out["trip_minutes"] == 20.0 and out["pickup_hour"] == 10 and str(out["pickup_date"]) == "2024-01-05"


def test_daily_upsert_is_idempotent(spark, tmp_path, monkeypatch):
    monkeypatch.setattr(config, "GOLD_DAILY", str(tmp_path / "daily"))
    schema = "pickup_date date, trips long, revenue double"
    day1 = spark.createDataFrame([(date(2024, 1, 1), 10, 100.0)], schema)
    gold.upsert_daily(spark, day1)
    gold.upsert_daily(spark, day1)  # re-run the same day
    revised = spark.createDataFrame([(date(2024, 1, 1), 12, 130.0), (date(2024, 1, 2), 5, 50.0)], schema)
    gold.upsert_daily(spark, revised)
    out = spark.read.format("delta").load(str(tmp_path / "daily")).orderBy("pickup_date").collect()
    assert [(r["trips"], r["revenue"]) for r in out] == [(12, 130.0), (5, 50.0)]
