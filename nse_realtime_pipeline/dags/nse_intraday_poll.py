"""Airflow DAG: poll NSE 1-minute bars every minute during market hours."""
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
    "retries": 2,
    "retry_delay": timedelta(seconds=30),
    "email_on_failure": False,
}

with DAG(
    dag_id="nse_intraday_poll",
    description="Fetch latest 1-minute NSE bars every minute during market hours",
    schedule="*/1 9-15 * * 1-5",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["nse", "market-data"],
) as dag:
    poll = BashOperator(
        task_id="poll_latest_bars",
        bash_command=f"cd {PROJECT_DIR} && {PYTHON} main.py --test-once",
        execution_timeout=timedelta(minutes=2),
    )
