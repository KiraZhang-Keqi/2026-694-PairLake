"""Shared failure handling and defaults for PairLake Airflow DAGs."""
from datetime import datetime, timedelta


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


def pipeline_failure_callback(context):
    """Record a task's final result without recording intermediate retries."""
    from dq.failure import record_final_pipeline_failure

    record_final_pipeline_failure(
        context,
        logical_date=_logical_date(context),
        try_number=_try_number(context),
        variant=_variant_from_context(context),
        status=_failure_status(context),
    )


DEFAULT_ARGS = {
    "owner": "A",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(hours=2),
    "on_failure_callback": pipeline_failure_callback,
}
