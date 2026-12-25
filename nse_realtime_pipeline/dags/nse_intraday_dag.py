import sys
from pathlib import Path

# Resolve the project directory robustly whether the DAG lives in
# <project>/dags/, <project>/Airflow/dags/, or <project>/.venv/Airflow/dags/.
_candidates = [
    Path(__file__).resolve().parent.parent,           # <project>/dags/ -> <project>
    Path(__file__).resolve().parent.parent.parent,    # <project>/Airflow/dags/ -> <project>
    Path(__file__).resolve().parent.parent.parent.parent,  # <project>/.venv/Airflow/dags/ -> <project>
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

from src.airflow_runner import run_intraday_cycle

with DAG(
    dag_id="nse_intraday",
    description="Fetch latest completed 1-minute NSE bars during market hours",
    schedule="*/1 9-15 * * 1-5",
    start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Kolkata"),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": pendulum.duration(minutes=1)},
    tags=["nse", "intraday"],
) as dag:
    PythonOperator(
        task_id="fetch_and_store",
        python_callable=run_intraday_cycle,
        op_kwargs={},
    )
