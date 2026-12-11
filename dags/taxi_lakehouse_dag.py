"""Airflow DAG: monthly NYC taxi lakehouse (bronze -> silver -> quality gate -> gold).

Set PROJECT_DIR to the folder containing run_pipeline.py (defaults to the repo root).
Test without a scheduler:  airflow dags test nyc_taxi_lakehouse 2024-01-01
"""
import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG

try:  # Airflow 3
    from airflow.providers.standard.operators.bash import BashOperator
except ImportError:  # Airflow 2
    from airflow.operators.bash import BashOperator

PROJECT_DIR = os.environ.get("PROJECT_DIR", str(Path(__file__).resolve().parent.parent))
PYTHON = os.environ.get("PROJECT_PYTHON", f"{PROJECT_DIR}/.venv/bin/python")

# Month is passed as a Jinja template: first 7 characters of the logical date, e.g. 2024-01.
MONTH = "{{ ds[:7] }}"
FILE = f"{PROJECT_DIR}/data/raw/yellow_tripdata_{MONTH}.parquet"
RUN = f"cd {PROJECT_DIR} && {PYTHON} run_pipeline.py --file {FILE} --month {MONTH}"

with DAG(
    dag_id="nyc_taxi_lakehouse",
    description="Bronze -> silver -> gold Delta Lake pipeline with row-count reconciliation",
    start_date=datetime(2024, 1, 1),
    schedule="@monthly",
    catchup=False,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    tags=["spark", "delta-lake", "medallion"],
) as dag:

    download = BashOperator(
        task_id="download_raw_file",
        bash_command=(
            f"mkdir -p {PROJECT_DIR}/data/raw && "
            f"[ -f {FILE} ] || curl -fL -o {FILE} "
            f"https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{MONTH}.parquet"
        ),
    )
    bronze = BashOperator(task_id="bronze_ingest", bash_command=f"{RUN} --stage bronze")
    # The silver step exits non-zero when bronze != rejected + duplicates + silver, so Airflow
    # marks the run failed and gold is never built from unreconciled data.
    silver = BashOperator(task_id="silver_validate_and_reconcile", bash_command=f"{RUN} --stage silver")
    gold = BashOperator(task_id="gold_star_schema_and_aggregates", bash_command=f"{RUN} --stage gold")

    download >> bronze >> silver >> gold
