"""Show Delta Lake transaction history and time travel on the gold daily table."""
from delta.tables import DeltaTable
from src import config
from src.spark_session import get_spark

spark = get_spark("delta-demo")
table = DeltaTable.forPath(spark, config.GOLD_DAILY)
history = table.history().select("version", "timestamp", "operation").orderBy("version")
print("\nDelta transaction log for gold/daily_metrics:")
history.show(truncate=False)

latest = history.agg({"version": "max"}).first()[0]
for v in sorted({0, latest}):
    n = spark.read.format("delta").option("versionAsOf", v).load(config.GOLD_DAILY).count()
    print(f"time travel: version {v} has {n} daily rows")
spark.stop()
