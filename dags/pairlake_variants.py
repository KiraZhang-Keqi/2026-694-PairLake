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

from pairlake_dag_common import (
    DEFAULT_ARGS, _failure_status, _logical_date, _try_number, pipeline_failure_callback,
)
from spark_jobs.pair_variants import registered_variants

VARIANTS_CONFIG = ROOT / "config" / "variants.yml"
VARIANTS = tuple(registered_variants(VARIANTS_CONFIG))


def _variant_failure_callback(context):
    task_instance = context.get("task_instance")
    task = getattr(task_instance, "task", None)
    task_id = getattr(task, "task_id", None)
    prefixes = ("run_variant_", "load_curated_", "quality_checks_curated_")
    prefix = next((value for value in prefixes if isinstance(task_id, str) and task_id.startswith(value)), None)
    if prefix is None:
        raise ValueError("variant failure callback received an unknown task id")
    variant_id = task_id[len(prefix):]
    if variant_id not in VARIANTS:
        raise ValueError(f"unknown variant in task id: {task_id}")
    scoped_context = dict(context)
    scoped_context["params"] = {**(context.get("params") or {}), "variant": variant_id}
    pipeline_failure_callback(scoped_context)


def _unscoped_failure_callback(context):
    from dq.failure import record_final_pipeline_failure

    record_final_pipeline_failure(
        context, logical_date=_logical_date(context), try_number=_try_number(context),
        variant=None, status=_failure_status(context),
    )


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
        "warmup_from_formation": Param(
            False, type="boolean",
            description="Use formation-period prices to warm up rolling signals",
        ),
    },
    tags=["pairlake", "variants", "manual"],
) as dag:
    register = BashOperator(
        task_id="register_variants",
        bash_command="python -m dq.meta_log register && python -m dq.variants",
        on_failure_callback=_unscoped_failure_callback,
    )
    init_warehouse = BashOperator(
        task_id="init_warehouse",
        bash_command=(
            "python /opt/airflow/warehouse/init_db.py "
            "--tickers-file /opt/airflow/config/universe_milestone.csv"
        ),
        on_failure_callback=_unscoped_failure_callback,
    )
    impact = BashOperator(
        task_id="dq_impact",
        bash_command="python -m dq.impact --run-id 'pairlake_variants.dq_impact.{{ run_id }}.{{ ds }}.{{ ti.try_number }}'",
        on_failure_callback=_unscoped_failure_callback,
    )
    register >> init_warehouse
    for variant_id in VARIANTS:
        run_id = (
            f"pairlake_variants.run_variant_{variant_id}.{{{{ run_id }}}}."
            f"{{{{ ds }}}}.{{{{ ti.try_number }}}}"
        )
        run = BashOperator(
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
                "{% if params.warmup_from_formation %}--warmup-from-formation {% endif %}"
                # pairs on the 191 dev tickers (team decision); prices cover more, so those are left out
                "--sector-csv /opt/airflow/config/universe_dev.csv --unmapped-ticker-policy permissive "
                "--prices-root s3a://lake/processed/prices "
                "--curated-root s3a://lake/curated "
                "--log-meta "
                f"--run-id {quote(run_id)}"
            ),
        )
        load = BashOperator(
            task_id=f"load_curated_{variant_id}",
            execution_timeout=timedelta(hours=2),
            on_failure_callback=_variant_failure_callback,
            bash_command=(
                "python /opt/airflow/warehouse/load_curated.py "
                f"--variant {quote(variant_id)} "
                "--formation-start '{{ params.formation_start }}' "
                "--formation-end '{{ params.formation_end }}' "
                "--test-start '{{ params.test_start }}' "
                "--test-end '{{ params.test_end }}' "
                f"--run-id 'pairlake_variants.load_curated_{variant_id}.{{{{ run_id }}}}.{{{{ ds }}}}.{{{{ ti.try_number }}}}'"
            ),
        )
        quality = BashOperator(
            task_id=f"quality_checks_curated_{variant_id}",
            on_failure_callback=_variant_failure_callback,
            bash_command=(
                "python /opt/airflow/warehouse/quality_curated.py "
                f"--variant {quote(variant_id)} "
                f"--run-id 'pairlake_variants.quality_checks_curated_{variant_id}.{{{{ run_id }}}}.{{{{ ds }}}}.{{{{ ti.try_number }}}}'"
            ),
        )
        init_warehouse >> run >> load >> quality >> impact
