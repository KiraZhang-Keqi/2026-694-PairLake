"""Issue #38: testable Airflow failure callback helpers."""


def failure_status(exception):
    text = repr(exception).lower() if exception is not None else ""
    if "exit code 2" in text or "exit status 2" in text or "status 2" in text:
        return "blocked"
    return "failed"


def should_record_final_failure(context):
    task_instance = context.get("task_instance")
    if task_instance is None:
        return False
    task = getattr(task_instance, "task", None)
    max_tries = getattr(task, "max_tries", 0)
    try_number = getattr(task_instance, "try_number", 1)
    return try_number > max_tries


def record_final_pipeline_failure(context, *, logical_date, try_number, variant, status):
    """Write only the final failure/blocked state to meta.pipeline_runs."""
    task_instance = context.get("task_instance")
    if task_instance is None or not should_record_final_failure(context):
        return None

    from dq import meta_log

    dag = context.get("dag")
    dag_id = getattr(dag, "dag_id", "pairlake_daily")
    task_id = getattr(task_instance, "task_id", "unknown")
    run_id = f"{dag_id}.{task_id}.{logical_date}.{try_number}"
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
    return meta_run_id
