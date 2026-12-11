"""Silver layer: conform types, validate, de-duplicate, quarantine rejects."""
import logging
from pyspark.sql import DataFrame, Window, functions as F
from . import config

log = logging.getLogger(__name__)

KEY_COLS = ["VendorID", "tpep_pickup_datetime", "tpep_dropoff_datetime", "PULocationID", "DOLocationID", "total_amount"]


def conform(df: DataFrame) -> DataFrame:
    """Standardize names and types and derive trip fields."""
    out = (
        df.select(
            F.col("VendorID").cast("int").alias("vendor_id"),
            F.col("tpep_pickup_datetime").alias("pickup_ts"),
            F.col("tpep_dropoff_datetime").alias("dropoff_ts"),
            F.col("passenger_count").cast("int").alias("passenger_count"),
            F.col("trip_distance").cast("double").alias("trip_distance"),
            F.col("PULocationID").cast("int").alias("pickup_zone_id"),
            F.col("DOLocationID").cast("int").alias("dropoff_zone_id"),
            F.col("payment_type").cast("int").alias("payment_type"),
            F.col("fare_amount").cast("double").alias("fare_amount"),
            F.col("tip_amount").cast("double").alias("tip_amount"),
            F.col("total_amount").cast("double").alias("total_amount"),
            "source_file",
        )
        .withColumn("trip_minutes", (F.unix_timestamp("dropoff_ts") - F.unix_timestamp("pickup_ts")) / 60.0)
        .withColumn("pickup_date", F.to_date("pickup_ts"))
        .withColumn("pickup_hour", F.hour("pickup_ts"))
    )
    return out


def reject_reason(expected_month_start: str, expected_month_end: str):
    """First failing rule per row (null when the row is valid)."""
    c = F
    return (
        c.when(c.col("pickup_ts").isNull() | c.col("dropoff_ts").isNull(), "missing_timestamp")
        .when(c.col("pickup_zone_id").isNull() | c.col("dropoff_zone_id").isNull(), "missing_zone")
        .when(
            (c.col("pickup_date") < c.lit(expected_month_start).cast("date"))
            | (c.col("pickup_date") > c.lit(expected_month_end).cast("date")),
            "pickup_outside_file_month",
        )
        .when(c.col("trip_minutes") <= 0, "non_positive_duration")
        .when(c.col("trip_minutes") > config.MAX_TRIP_MINUTES, "duration_too_long")
        .when(c.col("trip_distance") <= 0, "non_positive_distance")
        .when(c.col("trip_distance") > config.MAX_TRIP_MILES, "distance_too_long")
        .when(c.col("fare_amount") <= 0, "non_positive_fare")
        .when(c.col("fare_amount") > config.MAX_FARE, "fare_too_high")
        .when(
            c.col("passenger_count").isNotNull()
            & ((c.col("passenger_count") < 1) | (c.col("passenger_count") > config.MAX_PASSENGERS)),
            "invalid_passenger_count",
        )
    )


def split_valid_rejected(conformed: DataFrame, month_start: str, month_end: str):
    flagged = conformed.withColumn("reject_reason", reject_reason(month_start, month_end))
    return flagged.where(F.col("reject_reason").isNull()).drop("reject_reason"), flagged.where(F.col("reject_reason").isNotNull())


def deduplicate(df: DataFrame) -> DataFrame:
    """Keep one row per natural key (exact duplicate trips)."""
    w = Window.partitionBy(*["vendor_id", "pickup_ts", "dropoff_ts", "pickup_zone_id", "dropoff_zone_id", "total_amount"]).orderBy("source_file")
    return df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


def build(spark, source_file, month_start, month_end):
    """Bronze -> silver for one source file. Returns a dict of counts for reconciliation."""
    bronze = spark.read.format("delta").load(config.BRONZE_TRIPS).where(F.col("source_file") == source_file)
    n_bronze = bronze.count()
    valid, rejected = split_valid_rejected(conform(bronze), month_start, month_end)
    deduped = deduplicate(valid)
    n_valid, n_rejected, n_clean = valid.count(), rejected.count(), deduped.count()
    n_dupes = n_valid - n_clean

    rejected_out = rejected.withColumn("rejected_at", F.current_timestamp())
    (deduped.write.format("delta").mode("overwrite").option("replaceWhere", f"source_file = '{source_file}'").save(config.SILVER_TRIPS))
    (rejected_out.write.format("delta").mode("overwrite").option("replaceWhere", f"source_file = '{source_file}'").save(config.SILVER_REJECTS))

    reasons = {r["reject_reason"]: r["n"] for r in rejected.groupBy("reject_reason").agg(F.count("*").alias("n")).collect()}
    counts = {
        "bronze_rows": n_bronze,
        "rejected_rows": n_rejected,
        "duplicate_rows_removed": n_dupes,
        "silver_rows": n_clean,
        "reject_reasons": dict(sorted(reasons.items(), key=lambda kv: -kv[1])),
    }
    counts["reconciles"] = (n_bronze == n_rejected + n_dupes + n_clean)
    log.info("silver: %s", counts)
    return counts
