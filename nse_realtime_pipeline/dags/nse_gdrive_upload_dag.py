import sys
from pathlib import Path

_candidates = [
    Path(__file__).resolve().parent.parent,
    Path(__file__).resolve().parent.parent.parent,
    Path(__file__).resolve().parent.parent.parent.parent,
]
_PROJECT_DIR = None
for _cand in _candidates:
    if (_cand / "src" / "airflow_runner.py").exists():
        _PROJECT_DIR = _cand
        break
if _PROJECT_DIR is None:
    _PROJECT_DIR = _candidates[0]
sys.path.insert(0, str(_PROJECT_DIR))

import pendulum
from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator

from src.airflow_runner import upload_day_to_gdrive

with DAG(
    dag_id="nse_gdrive_upload",
    description="Upload the day's generated CSV/Parquet/DuckDB files to Google Drive (independent backup job)",
    schedule="0 16 * * 1-5",
    start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Kolkata"),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 3, "retry_delay": pendulum.duration(minutes=5)},
    tags=["nse", "backup", "drive"],
) as dag:
    upload = PythonOperator(
        task_id="upload_to_drive",
        python_callable=upload_day_to_gdrive,
    )
