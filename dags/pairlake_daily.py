"""Issue #35: the PairLake daily data pipeline (DAG v1).

The DAG deliberately connects the existing CLI contracts rather than
duplicating ingestion, DQ, Spark, or warehouse logic.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator


def _logical_date(context):
    dag_run = context.get("dag_run")
    if dag_run is not None:
        return str(dag_run.logical_date.date())
    task_instance = context.get("task_instance")
    if task_instance is not None:
        return str(task_instance.execution_date.date())
    return datetime.now().date().isoformat()


def _try_number(context):
    task_instance = context.get("task_instance")
    if task_instance is None:
        return 1
    return getattr(task_instance, "try_number", 1)


def _failure_status(context):
    exception = context.get("exception")
    text = repr(exception).lower() if exception is not None else ""
    if "exit code 2" in text or "exit status 2" in text or "status 2" in text:
        return "blocked"
    return "failed"


def _should_record_final_failure(context):
    task_instance = context.get("task_instance")
    if task_instance is None:
        return False
    task = getattr(task_instance, "task", None)
    max_tries = getattr(task, "max_tries", 0)
    return _try_number(context) > max_tries


def _variant_from_context(context):
    params = context.get("params")
    if isinstance(params, dict) and params.get("variant"):
        return params["variant"]

    dag_run = context.get("dag_run")
    conf = getattr(dag_run, "conf", None) if dag_run is not None else None
    if isinstance(conf, dict) and conf.get("variant"):
        return conf["variant"]
    params = getattr(dag_run, "conf", None) if dag_run is not None else None
    if isinstance(params, dict) and params.get("params"):
        variant = params["params"].get("variant")
        if variant:
            return variant
    return "yf_raw_survivors"


HOLIDAY_GUARD = (
    "python -c \"import datetime as dt, pandas_market_calendars as m; "
    "d=dt.date.fromisoformat('{{ ds }}'); "
    "raise SystemExit(0 if len(m.get_calendar('NYSE').valid_days(d,d)) == 0 else 1)\" "
    "&& echo 'NYSE holiday: skipping data work'"
)


def pipeline_failure_callback(context):
    """Record a task's final result without recording intermediate retries.

    Airflow calls failure callbacks for retryable task failures.  A task is
    considered final when its current try number is greater than max_tries.
    """
    task_instance = context.get("task_instance")
    if not _should_record_final_failure(context):
        return

    from dq import meta_log

    task = getattr(task_instance, "task", None)
    dag = context.get("dag")
    dag_id = getattr(dag, "dag_id", "pairlake_daily")
    task_id = getattr(task_instance, "task_id", "unknown")
    logical_date = _logical_date(context)
    try_number = _try_number(context)
    variant = _variant_from_context(context)
    run_id = f"{dag_id}.{task_id}.{logical_date}.{try_number}"
    status = _failure_status(context)
    exception = context.get("exception")
    error = None if exception is None else str(exception)[:10000]

    meta_run_id = meta_log.log_run_start(
        task_id,
        variant_id=variant,
        logical_date=logical_date,
        dag_id=dag_id,
        run_id=run_id,
    )
    meta_log.log_run_end(meta_run_id, status=status, error=error)


DEFAULT_ARGS = {
    "owner": "A",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(hours=2),
    "on_failure_callback": pipeline_failure_callback,
}


with DAG(
    dag_id="pairlake_daily",
    description="PairLake daily raw-to-warehouse pipeline",
    start_date=datetime(2024, 1, 1),
    schedule="0 22 * * 1-5",
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    params={"variant": "yf_raw_survivors"},
    tags=["pairlake", "phase-3", "daily"],
) as dag:
    register_variants = BashOperator(
        task_id="register_variants",
        execution_timeout=timedelta(minutes=10),
        bash_command="python -m dq.variants",
    )

    extract_securities = BashOperator(
        task_id="extract_securities",
        execution_timeout=timedelta(hours=1),
        bash_command=(
            "python -m ingestion.securities "
            "--tickers-file /opt/airflow/config/universe_dev.csv "
            "--run-id pairlake_daily.extract_securities.{{ ds }}.{{ ti.try_number }}"
        ),
    )

    extract_corporate_actions = BashOperator(
        task_id="extract_corporate_actions",
        execution_timeout=timedelta(hours=2),
        bash_command=(
            "python -m ingestion.corporate_actions "
            "--tickers-file /opt/airflow/config/universe_dev.csv "
            "--run-id pairlake_daily.extract_corporate_actions.{{ ds }}.{{ ti.try_number }}"
        ),
    )

    extract = BashOperator(
        task_id="extract",
        execution_timeout=timedelta(hours=1),
        bash_command=(
            "python -m ingestion.prices "
            "--start {{ ds }} --end {{ ds }} "
            "--source {{ 'tiingo' if params.variant.startswith('tiingo') else 'yfinance' }} "
            "--tickers-file /opt/airflow/config/universe_dev.csv "
            "--run-id pairlake_daily.extract.{{ ds }}.{{ ti.try_number }}"
        ),
    )

    validate_schema = BashOperator(
        task_id="validate_schema",
        bash_command=(
            "python -m dq.raw_checks --stage schema "
            "--source {{ 'tiingo' if params.variant.startswith('tiingo') else 'yfinance' }} "
            "--dt {{ ds }} "
            "--run-id pairlake_daily.validate_schema.{{ ds }}.{{ ti.try_number }}"
        ),
    )

    quality_checks_raw = BashOperator(
        task_id="quality_checks_raw",
        bash_command=(
            "python -m dq.raw_checks --stage quality "
            "--source {{ 'tiingo' if params.variant.startswith('tiingo') else 'yfinance' }} "
            "--tickers-file /opt/airflow/config/universe_dev.csv "
            "--dt {{ ds }} "
            "--run-id pairlake_daily.quality_checks_raw.{{ ds }}.{{ ti.try_number }}"
        ),
    )

    spark_clean_adjust = BashOperator(
        task_id="spark_clean_adjust",
        execution_timeout=timedelta(hours=3),
        bash_command=(
            "("
            + HOLIDAY_GUARD
            + ") || (spark-submit /opt/airflow/spark_jobs/clean_prices.py "
            "--variant {{ params.variant }} --date {{ ds }} "
            "--run-id pairlake_daily.spark_clean_adjust.{{ ds }}.{{ ti.try_number }} "
            "&& spark-submit /opt/airflow/spark_jobs/adjust_prices.py "
            "--variant {{ params.variant }} --date {{ ds }} "
            "--run-id pairlake_daily.spark_clean_adjust.{{ ds }}.{{ ti.try_number }})"
        ),
    )

    build_trading_calendar = BashOperator(
        task_id="build_trading_calendar",
        execution_timeout=timedelta(hours=1),
        bash_command=(
            "spark-submit /opt/airflow/spark_jobs/trading_calendar.py build "
            "--start 2015-01-01 --end 2027-12-31 "
            "--run-id pairlake_daily.build_trading_calendar.{{ ds }}.{{ ti.try_number }}"
        ),
    )

    quality_checks_staging = BashOperator(
        task_id="quality_checks_staging",
        bash_command=(
            HOLIDAY_GUARD
            + " || spark-submit /opt/airflow/spark_jobs/trading_calendar.py check "
            "--variant {{ params.variant }} --start {{ macros.ds_add(ds, -30) }} --end {{ ds }} "
            "--run-id pairlake_daily.quality_checks_staging.{{ ds }}.{{ ti.try_number }}"
        ),
    )

    init_warehouse = BashOperator(
        task_id="init_warehouse",
        execution_timeout=timedelta(hours=1),
        bash_command="python /opt/airflow/warehouse/init_db.py",
    )

    load_duckdb = BashOperator(
        task_id="load_duckdb",
        execution_timeout=timedelta(hours=2),
        bash_command=(
            "python /opt/airflow/warehouse/load_prices.py "
            "--variant {{ params.variant }} --date {{ ds }} "
            "--run-id pairlake_daily.load_duckdb.{{ ds }}.{{ ti.try_number }}"
        ),
    )

    update_metadata = BashOperator(
        task_id="update_metadata",
        bash_command=(
            "python -m dq.meta_log register "
            "&& python -m dq.variants --check"
        ),
    )

    (
        register_variants
        >> [extract_securities, extract_corporate_actions]
        >> extract
        >> validate_schema
        >> quality_checks_raw
        >> build_trading_calendar
        >> spark_clean_adjust
        >> quality_checks_staging
        >> init_warehouse
        >> load_duckdb
        >> update_metadata
    )
