"""Issue #38: testable Airflow failure callback helpers."""


def failure_status(exception):
    text = repr(exception).lower() if exception is not None else ""
    if "exit code 2" in text or "exit status 2" in text or "status 2" in text:
        return "blocked"
    return "failed"


def attempted_try(task_instance):
    """The attempt that just ran.

    Airflow < 2.10 bumps `try_number` as soon as a task stops running, so inside a
    failure callback it already names the *next* attempt; `prev_attempted_tries`
    is the one that failed. (Airflow 2.10+ no longer bumps it.)
    """
    if task_instance is None:
        return 1
    previous = getattr(task_instance, "prev_attempted_tries", None)
    if isinstance(previous, int) and previous > 0:
        return previous
    return getattr(task_instance, "try_number", 1)


def should_record_final_failure(context):
    task_instance = context.get("task_instance")
    if task_instance is None:
        return False
    task = getattr(task_instance, "task", None)
    max_tries = getattr(task, "max_tries", 0)
    return attempted_try(task_instance) > max_tries


def record_final_pipeline_failure(context, *, logical_date, try_number, variant, status):
    """Write only the final failure/blocked state to meta.pipeline_runs.

    The run_id matches the one the task's own job logged (same dag/task/date/try), so a
    job that already recorded its failure keeps its row, task name and error message.
    """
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

    return meta_log.record_final_failure(
        run_id,
        task_id=task_id,
        variant_id=variant,
        logical_date=logical_date,
        dag_id=dag_id,
        status=status,
        error=error,
    )
