"""#17: run scripts/healthcheck.py from Airflow. Trigger manually in the UI."""
from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="healthcheck",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["infra"],
) as dag:
    BashOperator(
        task_id="run_healthcheck",
        bash_command="python /opt/airflow/scripts/healthcheck.py",
    )
