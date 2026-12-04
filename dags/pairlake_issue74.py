"""Manual, isolated missing-days and corruption scenario."""
from datetime import datetime, timedelta
from pathlib import Path
import subprocess
import sys

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import PythonOperator


def run_scenario(**context):
    params = context["params"]
    argv = []
    for key in ("formation_start", "formation_end", "test_start", "test_end", "spike_date", "ticker"):
        argv.extend(["--" + key.replace("_", "-"), params[key]])
    for day in params["drop_dates"]:
        argv.extend(["--drop-date", day])
    subprocess.run(
        [sys.executable, "-m", "experiments.scenarios.missing_days_corrupted_data.run", *argv],
        cwd=Path(__file__).resolve().parents[1], check=True,
    )


with DAG(
    dag_id="pairlake_issue74",
    description="Isolated missing-day, price-spike and corrupt-file experiment",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "A", "retries": 0},
    params={
        "formation_start": Param("2024-05-01", type="string", format="date"),
        "formation_end": Param("2024-05-22", type="string", format="date"),
        "test_start": Param("2024-05-23", type="string", format="date"),
        "test_end": Param("2024-05-31", type="string", format="date"),
        "spike_date": Param("2024-05-14", type="string", format="date"),
        "drop_dates": Param(["2024-05-08", "2024-05-22"], type="array", minItems=1),
        "ticker": Param("AAPL", type="string", minLength=1),
    },
    tags=["pairlake", "scenario", "issue-74"],
) as dag:
    PythonOperator(
        task_id="run_isolated_scenario",
        python_callable=run_scenario,
        execution_timeout=timedelta(hours=8),
    )
