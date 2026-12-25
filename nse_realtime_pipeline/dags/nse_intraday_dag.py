import sys  # noqa: I001
sys.path.insert(0, '/home/ee_2018_mrdhodare/Git/N473N_NSE_RISK/nse_realtime_pipeline')
import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator

from airflow_runner import run_intraday_cycle

PROJECT_DIR = "/home/ee_2018_mrdhodare/Git/N473N_NSE_RISK/nse_realtime_pipeline"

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
