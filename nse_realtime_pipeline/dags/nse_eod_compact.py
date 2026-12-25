"""Airflow DAG: compact today's NSE CSVs into Parquet after market close."""
import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

PROJECT_DIR = os.environ.get(
    "NSE_PIPELINE_DIR",
    "/home/ee_2018_mrdhodare/Git/N473N_NSE_RISK/nse_realtime_pipeline",
)
PYTHON = os.path.join(PROJECT_DIR, ".venv", "bin", "python")

default_args = {
    "owner": "nse_pipeline",
    "depends_on_past": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=2),
    "email_on_failure": False,
}

with DAG(
    dag_id="nse_eod_compact",
    description="Compact today's NSE CSVs into Parquet after market close",
    schedule="35 15 * * 1-5",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["nse", "market-data"],
) as dag:
    compact = BashOperator(
        task_id="compact_today",
        bash_command=f"cd {PROJECT_DIR} && {PYTHON} main.py --compact",
        execution_timeout=timedelta(minutes=10),
    )
