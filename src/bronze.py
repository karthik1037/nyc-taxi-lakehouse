"""Bronze layer: land raw trip files as Delta with ingestion metadata (no cleaning)."""
import logging
from pyspark.sql import functions as F
from . import config

log = logging.getLogger(__name__)


def ingest(spark, source_path):
    """Read one raw parquet file and replace that file's slice of the bronze table.

    Re-running the same file replaces only its own rows (replaceWhere on source_file),
    so the load is idempotent and other months are untouched.
    """
    source_file = source_path.split("/")[-1]
    df = (
        spark.read.parquet(source_path)
        .withColumn("source_file", F.lit(source_file))
        .withColumn("ingested_at", F.current_timestamp())
    )
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"source_file = '{source_file}'")
        .option("mergeSchema", "true")
        .save(config.BRONZE_TRIPS)
    )
    n = spark.read.format("delta").load(config.BRONZE_TRIPS).where(F.col("source_file") == source_file).count()
    log.info("bronze: %s rows ingested from %s", n, source_file)
    return n
