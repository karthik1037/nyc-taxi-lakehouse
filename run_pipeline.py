"""Run the bronze -> silver -> gold pipeline for one monthly file.

    python run_pipeline.py --file data/raw/yellow_tripdata_2024-01.parquet --month 2024-01
"""
import argparse
import calendar
import json
import logging
import time
from pathlib import Path

from src import bronze, config, gold, silver
from src.spark_session import get_spark

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("pipeline")


def month_bounds(month):
    year, mon = map(int, month.split("-"))
    last = calendar.monthrange(year, mon)[1]
    return f"{year:04d}-{mon:02d}-01", f"{year:04d}-{mon:02d}-{last:02d}"


def stage(name, fn, summary):
    start = time.time()
    result = fn()
    summary["stages"][name] = {"seconds": round(time.time() - start, 1), "result": result}
    log.info("stage %s finished in %.1fs", name, time.time() - start)
    return result


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--file", required=True)
    parser.add_argument("--month", required=True, help="YYYY-MM, used to reject out-of-month pickups")
    parser.add_argument("--stage", choices=["all", "bronze", "silver", "gold"], default="all")
    args = parser.parse_args()

    source_file = Path(args.file).name
    month_start, month_end = month_bounds(args.month)
    spark = get_spark()
    summary = {"file": source_file, "month": args.month, "stages": {}}
    t0 = time.time()

    if args.stage in ("all", "bronze"):
        stage("bronze", lambda: bronze.ingest(spark, str(Path(args.file).resolve())), summary)
    if args.stage in ("all", "silver"):
        counts = stage("silver", lambda: silver.build(spark, source_file, month_start, month_end), summary)
        if not counts["reconciles"]:
            raise SystemExit("Row counts do not reconcile: bronze != rejected + duplicates + silver")
    if args.stage in ("all", "gold"):
        stage("gold", lambda: gold.build(spark), summary)

    summary["total_seconds"] = round(time.time() - t0, 1)
    config.REPORTS.mkdir(exist_ok=True)
    out = config.REPORTS / f"run_summary_{args.month}.json"
    out.write_text(json.dumps(summary, indent=2, default=str))
    log.info("run summary written to %s", out)
    print(json.dumps(summary, indent=2, default=str))
    spark.stop()


if __name__ == "__main__":
    main()
