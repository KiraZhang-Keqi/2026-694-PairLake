"""Manually run the PairLake analytical pipeline once for each registered variant."""
import sys
from datetime import datetime, timedelta
from pathlib import Path
from shlex import quote

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator

ROOT = Path(__file__).resolve().parents[1]
DAGS_DIR = Path(__file__).resolve().parent
for path in (str(ROOT), str(DAGS_DIR)):
    if path not in sys.path:
        sys.path.insert(0, path)

from pairlake_dag_common import DEFAULT_ARGS, pipeline_failure_callback
from spark_jobs.pair_variants import registered_variants

VARIANTS_CONFIG = ROOT / "config" / "variants.yml"
VARIANTS = tuple(registered_variants(VARIANTS_CONFIG))


def _variant_failure_callback(context):
    task_instance = context.get("task_instance")
    task = getattr(task_instance, "task", None)
    task_id = getattr(task, "task_id", None)
    prefix = "run_variant_"
    if not isinstance(task_id, str) or not task_id.startswith(prefix):
        raise ValueError("variant failure callback received an unknown task id")
    variant_id = task_id[len(prefix):]
    scoped_context = dict(context)
    scoped_context["params"] = {**(context.get("params") or {}), "variant": variant_id}
    pipeline_failure_callback(scoped_context)


with DAG(
    dag_id="pairlake_variants",
    description="Manually run PairLake analytical outputs for each registered variant",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    # each task is a whole Spark job (local mode, driver memory from SPARK_DRIVER_MEMORY):
    # run the variants one after another, or several drivers share the scheduler container's memory
    max_active_tasks=1,
    default_args=DEFAULT_ARGS,
    params={
        "formation_start": Param(
            None, type=["null", "string"], format="date",
            description="Inclusive start date for the formation window",
        ),
        "formation_end": Param(
            None, type=["null", "string"], format="date",
            description="Inclusive end date for the formation window",
        ),
        "test_start": Param(
            None, type=["null", "string"], format="date",
            description="Inclusive start date for the test window",
        ),
        "test_end": Param(
            None, type=["null", "string"], format="date",
            description="Inclusive end date for the test window",
        ),
    },
    tags=["pairlake", "variants", "manual"],
) as dag:
    for variant_id in VARIANTS:
        run_id = (
            f"pairlake_variants.{variant_id}.{{{{ ds }}}}."
            f"{{{{ run_id }}}}.{{{{ ti.try_number }}}}"
        )
        BashOperator(
            task_id=f"run_variant_{variant_id}",
            execution_timeout=timedelta(hours=4),
            on_failure_callback=_variant_failure_callback,
            cwd=str(ROOT),
            bash_command=(
                "spark-submit /opt/airflow/spark_jobs/pair_variants.py "
                "--variants-config /opt/airflow/config/variants.yml "
                f"--variant {quote(variant_id)} "
                "--formation-start '{{ params.formation_start }}' "
                "--formation-end '{{ params.formation_end }}' "
                "--test-start '{{ params.test_start }}' "
                "--test-end '{{ params.test_end }}' "
                "--sector-csv /opt/airflow/config/universe_dev.csv "
                "--prices-root s3a://lake/processed/prices "
                "--curated-root s3a://lake/curated "
                f"--run-id {quote(run_id)}"
            ),
        )
