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

from src.airflow_runner import compute_market_depth

with DAG(
    dag_id="nse_market_depth",
    description="Fetch bid/ask/qty market depth from NSEIndia via NSEPython (hourly)",
    schedule="0 * * * 1-5",
    start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Kolkata"),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": pendulum.duration(minutes=3)},
    tags=["nse", "market-depth"],
) as dag:
    depth = PythonOperator(
        task_id="compute_market_depth",
        python_callable=compute_market_depth,
    )
