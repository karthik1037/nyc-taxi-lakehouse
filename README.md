# NYC Taxi Lakehouse Pipeline (PySpark + Delta Lake)

A batch data pipeline that lands raw NYC yellow taxi trips, validates and cleans them, and builds an analytics-ready star schema, using the bronze / silver / gold (medallion) pattern on Delta Lake.

## Architecture

| Layer | What it does | Output (Delta tables) |
|---|---|---|
| Bronze | Lands the raw parquet file as-is, adds `source_file` and `ingested_at`; re-running a file replaces only that file's rows (`replaceWhere`) | `bronze/trips` |
| Silver | Standardizes names and types, derives trip minutes, date and hour, applies 10 data quality rules, removes exact duplicates, quarantines failures with a reason | `silver/trips`, `silver/trips_rejected` |
| Gold | Star schema (`fact_trips` partitioned by date, `dim_zone`) and Spark SQL aggregates using joins, a CTE, `LAG` and `RANK`; daily metrics are upserted with Delta `MERGE` | `fact_trips`, `dim_zone`, `daily_metrics`, `hourly_demand`, `top_pickup_zones` |

A reconciliation check stops the run if `bronze rows != rejected + duplicates removed + silver rows`.
`dags/taxi_lakehouse_dag.py` orchestrates download, bronze, silver and gold as an Airflow DAG with retries.

## Run it (macOS)

Requires Java 8, 11 or 17 (Spark runs on the JVM; check with `java -version`) and Python 3.10+.

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
mkdir -p data/raw
curl -L -o data/raw/yellow_tripdata_2024-01.parquet https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet
curl -L -o data/raw/taxi_zone_lookup.csv https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv
python run_pipeline.py --file data/raw/yellow_tripdata_2024-01.parquet --month 2024-01
python delta_demo.py          # Delta history and time travel
python -m pytest -q           # 7 tests
```

The first run downloads the Delta Lake jars, so it needs internet and takes a little longer.

## Results (January 2024 file)

| Metric | Value |
|---|---|
| Raw trips ingested | 2,964,624 |
| Rejected (quarantined with reason) | 127,496 |
| Exact duplicates removed | 0 |
| Clean silver / gold fact rows | 2,837,128 |
| Rejection reasons | non-positive distance 59,591; non-positive fare 34,528; invalid passenger count 30,658; duration too long 1,772; non-positive duration 870; distance too long 59; pickup outside file month 18 |
| Zones in `dim_zone` | 265 |
| Daily metric rows | 31 |
| Busiest pickup zone | Midtown Center (138,549 trips) |
| End-to-end runtime | 73.5 seconds on a MacBook Pro (bronze 23.6 s, silver 23.0 s, gold 26.9 s) |
| Reconciliation | passes |

Re-running a stage gives identical counts (idempotent). Duplicate removal is covered by a unit test; this month's file contained none.

## Tests

7 pytest tests (all passing) on a local Spark session: each quality rule and its reject reason, null passenger counts allowed, de-duplication, row-count reconciliation, derived columns, and an idempotent Delta `MERGE` upsert. Tests do not depend on the machine's time zone.

## Limitations

Local single-machine Spark, not a cluster. One monthly file at a time. The Airflow DAG is provided but was not run in the build environment.
