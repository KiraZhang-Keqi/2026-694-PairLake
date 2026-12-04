"""Issue #35: the PairLake daily data pipeline (DAG v2).

The DAG deliberately connects the existing CLI contracts rather than
duplicating ingestion, DQ, Spark, or warehouse logic.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator, PythonOperator
from airflow.utils.trigger_rule import TriggerRule

from pairlake_dag_common import (
    DEFAULT_ARGS,
    _failure_status,
    _try_number,
    _variant_from_context,
    pipeline_failure_callback,
)
from pairlake_windows import (
    check_formation_transition,
    daily_branch_target,
    get_successful_formation,
    lake_dates_and_price_dates,
    pair_stats_output_exists,
    record_successful_formation,
    resolve_test_window,
    select_formation_window,
    weekly_branch_target,
)


def _should_record_final_failure(context):
    task_instance = context.get("task_instance")
    if task_instance is None:
        return False
    task = getattr(task_instance, "task", None)
    max_tries = getattr(task, "max_tries", 0)
    return _try_number(context) > max_tries
HOLIDAY_GUARD = (
    "python -c \"import datetime as dt, pandas_market_calendars as m; "
    "d=dt.date.fromisoformat('{{ ds }}'); "
    "raise SystemExit(0 if len(m.get_calendar('NYSE').valid_days(d,d)) == 0 else 1)\" "
    "&& echo 'NYSE holiday: skipping data work'"
)


def _select_weekly_window(**context):
    variant = _variant_from_context(context)
    trading_dates, available_dates = lake_dates_and_price_dates(variant)
    return select_formation_window(context["ds"], trading_dates, available_dates)


def _weekly_screening_branch(**context):
    if datetime.fromisoformat(context["ds"]).weekday() != 0:
        return "skip_weekly_screening"
    variant = _variant_from_context(context)
    trading_dates, _ = lake_dates_and_price_dates(variant)
    return weekly_branch_target(context["ds"], trading_dates)


def _record_successful_window(**context):
    from airflow.models import Variable

    marker = context["ti"].xcom_pull(task_ids="select_weekly_window")
    if marker is None:
        raise RuntimeError("weekly screening completed without a formation window")
    return record_successful_formation(
        _variant_from_context(context),
        context["ds"],
        marker,
        lambda key: Variable.get(key, default_var=None, deserialize_json=True),
        lambda key, value: Variable.set(key, value, serialize_json=True),
    )


def _resolve_formation_window(**context):
    from airflow.models import Variable

    variant = _variant_from_context(context)
    get_variable = lambda key: Variable.get(key, default_var=None, deserialize_json=True)
    marker = get_successful_formation(
        variant,
        context["ds"],
        get_variable,
        pair_stats_output_exists,
    )
    if marker is None:
        return None
    trading_dates, available_dates = lake_dates_and_price_dates(variant)
    logical_date = datetime.fromisoformat(context["ds"]).date()
    trading = sorted(day for day in trading_dates if day < logical_date)
    if logical_date in trading_dates and trading:
        previous_date = trading[-1]
        previous = get_successful_formation(variant, previous_date, get_variable, pair_stats_output_exists)
        from dq import meta_log
        from warehouse.common import connect

        with meta_log.connect() as meta_con:
            with meta_con.cursor() as cur:
                cur.execute("""SELECT run_id FROM meta.pipeline_runs
                    WHERE dag_id = 'pairlake_daily' AND task_id = 'load_curated' AND variant_id = %s
                      AND logical_date = %s AND status = 'success'
                    ORDER BY ended_at DESC LIMIT 1""", (variant, previous_date))
                prior_run = cur.fetchone()
        warehouse = connect(s3=False)
        try:
            open_positions, other_runs = warehouse.execute("""
                SELECT count(*) FILTER (WHERE f.position <> 0),
                       count(*) FILTER (WHERE f.run_id <> ? OR ? IS NULL)
                FROM fact_signal f JOIN dim_variant v USING (variant_key)
                WHERE v.variant_id = ? AND f.date_key = ?""",
                [prior_run[0] if prior_run else None, prior_run[0] if prior_run else None,
                 variant, int(previous_date.strftime("%Y%m%d"))]).fetchone()
        finally:
            warehouse.close()
        if other_runs:
            raise RuntimeError("previous trading day's signals do not match its successful daily curated load")
        check_formation_transition(marker, previous, prior_run is not None, open_positions)
    return resolve_test_window(marker, context["ds"], trading_dates, available_dates)


def _daily_analysis_branch(**context):
    marker = context["ti"].xcom_pull(task_ids="resolve_formation_window")
    if marker is None:
        return "skip_daily_signals_backtest"
    variant = _variant_from_context(context)
    trading_dates, available_dates = lake_dates_and_price_dates(variant)
    return daily_branch_target(
        context["ds"], trading_dates, available_dates, has_formation=True
    )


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
        bash_command="python -m dq.meta_log register && python -m dq.variants",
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
        bash_command="python /opt/airflow/warehouse/init_db.py --as-of {{ ds }}",
    )

    load_duckdb = BashOperator(
        task_id="load_duckdb",
        execution_timeout=timedelta(hours=2),
        bash_command=(
            "python /opt/airflow/warehouse/load_prices.py "
            "--variant {{ params.variant }} --start {{ macros.ds_add(ds, -7) }} --end {{ ds }} "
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

    weekly_screening_branch = BranchPythonOperator(
        task_id="weekly_screening_branch",
        python_callable=_weekly_screening_branch,
    )

    select_weekly_window = PythonOperator(
        task_id="select_weekly_window",
        python_callable=_select_weekly_window,
        execution_timeout=timedelta(minutes=30),
    )

    skip_weekly_screening = EmptyOperator(task_id="skip_weekly_screening")

    spark_pair_screening = BashOperator(
        task_id="spark_pair_screening",
        execution_timeout=timedelta(hours=3),
        bash_command=(
            "spark-submit /opt/airflow/spark_jobs/pair_candidates.py "
            "--variant {{ params.variant }} "
            "--formation-start {{ ti.xcom_pull(task_ids='select_weekly_window')['formation_start'] }} "
            "--formation-end {{ ti.xcom_pull(task_ids='select_weekly_window')['formation_end'] }} "
            # pairs on the 191 dev tickers (team decision); prices cover more, so those are left out
            "--sector-csv /opt/airflow/config/universe_dev.csv --unmapped-ticker-policy permissive "
            "--run-id pairlake_daily.spark_pair_screening.{{ ds }}.{{ ti.try_number }} "
            "&& spark-submit /opt/airflow/spark_jobs/pair_cointegration.py "
            "--variant {{ params.variant }} "
            "--formation-start {{ ti.xcom_pull(task_ids='select_weekly_window')['formation_start'] }} "
            "--formation-end {{ ti.xcom_pull(task_ids='select_weekly_window')['formation_end'] }}"
        ),
    )

    record_weekly_formation = PythonOperator(
        task_id="record_weekly_formation",
        python_callable=_record_successful_window,
    )

    resolve_formation_window = PythonOperator(
        task_id="resolve_formation_window",
        python_callable=_resolve_formation_window,
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    daily_analysis_branch = BranchPythonOperator(
        task_id="daily_analysis_branch",
        python_callable=_daily_analysis_branch,
    )

    skip_daily_signals_backtest = EmptyOperator(task_id="skip_daily_signals_backtest")

    spark_signals_backtest = BashOperator(
        task_id="spark_signals_backtest",
        execution_timeout=timedelta(hours=3),
        bash_command=(
            "spark-submit /opt/airflow/spark_jobs/pair_backtest.py "
            "--variant {{ params.variant }} "
            "--formation-start {{ ti.xcom_pull(task_ids='resolve_formation_window')['formation_start'] }} "
            "--formation-end {{ ti.xcom_pull(task_ids='resolve_formation_window')['formation_end'] }} "
            "--test-start {{ ti.xcom_pull(task_ids='resolve_formation_window')['test_start'] }} "
            "--test-end {{ ds }} "
            "--daily-position-state "
            "--warmup-start {{ ti.xcom_pull(task_ids='resolve_formation_window')['formation_start'] }}"
        ),
    )

    finalize_pair_funnel = BashOperator(
        task_id="finalize_pair_funnel",
        execution_timeout=timedelta(hours=2),
        bash_command=(
            "spark-submit /opt/airflow/spark_jobs/finalize_pair_funnel.py "
            "--variant {{ params.variant }} "
            "--formation-start {{ ti.xcom_pull(task_ids='resolve_formation_window')['formation_start'] }} "
            "--formation-end {{ ti.xcom_pull(task_ids='resolve_formation_window')['formation_end'] }} "
            "--test-start {{ ti.xcom_pull(task_ids='resolve_formation_window')['test_start'] }} "
            "--test-end {{ ds }}"
        ),
    )

    load_curated = BashOperator(
        task_id="load_curated",
        execution_timeout=timedelta(hours=2),
        bash_command=(
            "python /opt/airflow/warehouse/load_curated.py "
            "--variant {{ params.variant }} "
            "--formation-start {{ ti.xcom_pull(task_ids='resolve_formation_window')['formation_start'] }} "
            "--formation-end {{ ti.xcom_pull(task_ids='resolve_formation_window')['formation_end'] }} "
            "--test-start {{ ti.xcom_pull(task_ids='resolve_formation_window')['test_start'] }} "
            "--test-end {{ ds }} "
            "--run-id pairlake_daily.load_curated.{{ ds }}.{{ ti.try_number }}"
        ),
    )

    skip_curated_load = EmptyOperator(task_id="skip_curated_load")

    dq_impact = BashOperator(
        task_id="dq_impact",
        execution_timeout=timedelta(hours=1),
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
        bash_command=(
            "python -m dq.impact "
            "--run-id pairlake_daily.dq_impact.{{ ds }}.{{ ti.try_number }}"
        ),
    )

    quality_checks_curated = BashOperator(
        task_id="quality_checks_curated",
        execution_timeout=timedelta(hours=1),
        bash_command=(
            "python /opt/airflow/warehouse/quality_curated.py "
            "--variant {{ params.variant }} "
            "--run-id pairlake_daily.quality_checks_curated.{{ ds }}.{{ ti.try_number }}"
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

    update_metadata >> weekly_screening_branch
    weekly_screening_branch >> [select_weekly_window, skip_weekly_screening]
    select_weekly_window >> spark_pair_screening >> record_weekly_formation
    [record_weekly_formation, skip_weekly_screening] >> resolve_formation_window
    resolve_formation_window >> daily_analysis_branch
    daily_analysis_branch >> [spark_signals_backtest, skip_daily_signals_backtest]
    spark_signals_backtest >> finalize_pair_funnel >> load_curated
    skip_daily_signals_backtest >> skip_curated_load
    [load_curated, skip_curated_load] >> dq_impact >> quality_checks_curated
