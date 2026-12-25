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

from src.airflow_runner import (
    compute_fundamentals,
    compute_statistics,
    run_eod_compact,
    run_final_fetch,
)

with DAG(
    dag_id="nse_eod_compact",
    description="Final fetch of the 15:29 bar, then compact, compute statistics, and compute fundamentals",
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
    statistics = PythonOperator(
        task_id="compute_statistics",
        python_callable=compute_statistics,
    )
    fundamentals = PythonOperator(
        task_id="compute_fundamentals",
        python_callable=compute_fundamentals,
    )
    final_fetch >> compact >> statistics >> fundamentals
