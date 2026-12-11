"""Gold layer: star schema plus business aggregates, built with Spark SQL."""
import logging
from delta.tables import DeltaTable
from pyspark.sql import functions as F
from . import config

log = logging.getLogger(__name__)


def build_dim_zone(spark):
    zones = (
        spark.read.option("header", True).csv(config.ZONE_LOOKUP)
        .select(
            F.col("LocationID").cast("int").alias("zone_id"),
            F.col("Borough").alias("borough"),
            F.col("Zone").alias("zone"),
            F.col("service_zone"),
        )
    )
    zones.write.format("delta").mode("overwrite").save(config.GOLD_DIM_ZONE)
    return zones.count()


def build_fact_trips(spark):
    silver = spark.read.format("delta").load(config.SILVER_TRIPS)
    fact = silver.select(
        "vendor_id", "pickup_ts", "dropoff_ts", "pickup_date", "pickup_hour",
        "pickup_zone_id", "dropoff_zone_id", "payment_type", "passenger_count",
        "trip_distance", "trip_minutes", "fare_amount", "tip_amount", "total_amount", "source_file",
    )
    (fact.write.format("delta").mode("overwrite").option("overwriteSchema", "true").partitionBy("pickup_date").save(config.GOLD_FACT_TRIPS))
    return fact.count()


def build_aggregates(spark):
    spark.read.format("delta").load(config.GOLD_FACT_TRIPS).createOrReplaceTempView("fact_trips")
    spark.read.format("delta").load(config.GOLD_DIM_ZONE).createOrReplaceTempView("dim_zone")

    # Daily metrics with day-over-day revenue change (window function: LAG).
    daily = spark.sql("""
        WITH d AS (
            SELECT pickup_date,
                   COUNT(*)                              AS trips,
                   ROUND(SUM(total_amount), 2)           AS revenue,
                   ROUND(AVG(trip_distance), 2)          AS avg_miles,
                   ROUND(AVG(trip_minutes), 2)           AS avg_minutes,
                   ROUND(AVG(tip_amount / NULLIF(fare_amount, 0)) * 100, 2) AS avg_tip_pct
            FROM fact_trips
            GROUP BY pickup_date
        )
        SELECT d.*,
               ROUND((revenue - LAG(revenue) OVER (ORDER BY pickup_date))
                     / NULLIF(LAG(revenue) OVER (ORDER BY pickup_date), 0) * 100, 2) AS revenue_dod_pct
        FROM d
    """)
    upsert_daily(spark, daily)

    hourly = spark.sql("""
        SELECT pickup_hour, COUNT(*) AS trips, ROUND(AVG(total_amount), 2) AS avg_total
        FROM fact_trips GROUP BY pickup_hour ORDER BY pickup_hour
    """)
    hourly.write.format("delta").mode("overwrite").save(config.GOLD_HOURLY)

    top = spark.sql("""
        SELECT * FROM (
            SELECT z.borough, z.zone, COUNT(*) AS trips, ROUND(SUM(f.total_amount), 2) AS revenue,
                   RANK() OVER (ORDER BY COUNT(*) DESC) AS trip_rank
            FROM fact_trips f
            JOIN dim_zone z ON f.pickup_zone_id = z.zone_id
            GROUP BY z.borough, z.zone
        ) WHERE trip_rank <= 10 ORDER BY trip_rank
    """)
    top.write.format("delta").mode("overwrite").save(config.GOLD_TOP_ZONES)
    return {"daily_rows": daily.count(), "top_zone": top.first().asDict()}


def upsert_daily(spark, daily):
    """Delta MERGE: re-running a day updates it instead of duplicating it."""
    if not DeltaTable.isDeltaTable(spark, config.GOLD_DAILY):
        daily.write.format("delta").mode("overwrite").save(config.GOLD_DAILY)
        return
    target = DeltaTable.forPath(spark, config.GOLD_DAILY)
    (
        target.alias("t").merge(daily.alias("s"), "t.pickup_date = s.pickup_date")
        .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
    )


def build(spark):
    result = {
        "dim_zone_rows": build_dim_zone(spark),
        "fact_rows": build_fact_trips(spark),
    }
    result.update(build_aggregates(spark))
    log.info("gold: %s", result)
    return result
