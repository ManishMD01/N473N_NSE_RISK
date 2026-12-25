import sys
from pathlib import Path

PROJECT_DIR = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_DIR))

import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator

from airflow_runner import run_eod_compact, run_final_fetch, upload_day_to_gdrive

with DAG(
    dag_id="nse_eod_compact",
    description="Final fetch of the 15:29 bar, then compact the day's CSV into Parquet",
    schedule="31 15 * * 1-5",
    start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Kolkata"),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": pendulum.duration(minutes=2)},
    tags=["nse", "eod"],
) as dag:
    final_fetch = PythonOperator(
        task_id="final_fetch",
        python_callable=run_final_fetch,
    )
    compact = PythonOperator(
        task_id="compact_today",
        python_callable=run_eod_compact,
    )
    upload = PythonOperator(
        task_id="upload_to_drive",
        python_callable=upload_day_to_gdrive,
    )
    final_fetch >> compact >> upload
