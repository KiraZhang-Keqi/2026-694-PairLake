import sys
import types
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]


class _DummyOperator:
    def __init__(self, task_id, **kwargs):
        self.task_id = task_id
        self.kwargs = kwargs
        self.upstream_task_ids = set()
        self.downstream_task_ids = set()

    def __rshift__(self, other):
        targets = other if isinstance(other, list) else [other]
        for target in targets:
            self.downstream_task_ids.add(target.task_id)
            target.upstream_task_ids.add(self.task_id)
        return other

    def __rrshift__(self, other):
        sources = other if isinstance(other, list) else [other]
        for source in sources:
            source.downstream_task_ids.add(self.task_id)
            self.upstream_task_ids.add(source.task_id)
        return self


class _DummyDAG:
    def __init__(self, dag_id, **kwargs):
        self.dag_id = dag_id
        self.kwargs = kwargs

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False


def load_dag_module():
    airflow = types.ModuleType("airflow")
    airflow.DAG = _DummyDAG
    operators = types.ModuleType("airflow.operators")
    bash = types.ModuleType("airflow.operators.bash")
    bash.BashOperator = _DummyOperator
    empty = types.ModuleType("airflow.operators.empty")
    empty.EmptyOperator = _DummyOperator
    python = types.ModuleType("airflow.operators.python")
    python.BranchPythonOperator = _DummyOperator
    python.PythonOperator = _DummyOperator
    utils = types.ModuleType("airflow.utils")
    trigger_rule = types.ModuleType("airflow.utils.trigger_rule")
    trigger_rule.TriggerRule = types.SimpleNamespace(NONE_FAILED_MIN_ONE_SUCCESS="none_failed_min_one_success")
    sys.modules["airflow"] = airflow
    sys.modules["airflow.operators"] = operators
    sys.modules["airflow.operators.bash"] = bash
    sys.modules["airflow.operators.empty"] = empty
    sys.modules["airflow.operators.python"] = python
    sys.modules["airflow.utils"] = utils
    sys.modules["airflow.utils.trigger_rule"] = trigger_rule
    dags_dir = str(ROOT / "dags")
    if dags_dir not in sys.path:
        sys.path.insert(0, dags_dir)

    import importlib.util

    path = ROOT / "dags" / "pairlake_daily.py"
    spec = importlib.util.spec_from_file_location("pairlake_daily_test", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class PairLakeDailyDagTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.module = load_dag_module()

    def test_schedule_catchup_and_retries(self):
        dag = self.module.dag
        self.assertEqual(dag.kwargs["schedule"], "0 22 * * 1-5")
        self.assertFalse(dag.kwargs["catchup"])
        args = dag.kwargs["default_args"]
        self.assertEqual(args["retries"], 2)
        self.assertEqual(args["retry_delay"].total_seconds(), 300)

    def test_task_ids_and_dependency_chain_exist(self):
        tasks = {
            value.task_id: value
            for value in vars(self.module).values()
            if isinstance(value, _DummyOperator)
        }

        self.assertTrue({
            "register_variants",
            "extract_securities",
            "extract_corporate_actions",
            "extract",
            "validate_schema",
            "quality_checks_raw",
            "build_trading_calendar",
            "spark_clean_adjust",
            "quality_checks_staging",
            "init_warehouse",
            "load_duckdb",
            "update_metadata",
            "weekly_screening_branch",
            "select_weekly_window",
            "skip_weekly_screening",
            "spark_pair_screening",
            "record_weekly_formation",
            "resolve_formation_window",
            "daily_analysis_branch",
            "skip_daily_signals_backtest",
            "spark_signals_backtest",
            "finalize_pair_funnel",
            "load_curated",
            "dq_impact",
            "quality_checks_curated",
        }.issubset(tasks))

        self.assertIn("update_metadata", tasks["weekly_screening_branch"].upstream_task_ids)
        self.assertIn("select_weekly_window", tasks["spark_pair_screening"].upstream_task_ids)
        self.assertIn("spark_pair_screening", tasks["record_weekly_formation"].upstream_task_ids)
        self.assertEqual(
            tasks["resolve_formation_window"].upstream_task_ids,
            {"record_weekly_formation", "skip_weekly_screening"},
        )
        self.assertIn("resolve_formation_window", tasks["daily_analysis_branch"].upstream_task_ids)
        self.assertIn("daily_analysis_branch", tasks["spark_signals_backtest"].upstream_task_ids)
        self.assertIn("spark_signals_backtest", tasks["finalize_pair_funnel"].upstream_task_ids)
        self.assertEqual(
            tasks["load_curated"].upstream_task_ids,
            {"finalize_pair_funnel", "skip_daily_signals_backtest"},
        )
        self.assertIn("load_curated", tasks["dq_impact"].upstream_task_ids)
        self.assertIn("dq_impact", tasks["quality_checks_curated"].upstream_task_ids)

        self.assertIn("register_variants", tasks["extract_securities"].upstream_task_ids)
        self.assertIn("register_variants", tasks["extract_corporate_actions"].upstream_task_ids)
        self.assertEqual(
            tasks["extract"].upstream_task_ids,
            {"extract_securities", "extract_corporate_actions"},
        )

        chain = [
            "extract",
            "validate_schema",
            "quality_checks_raw",
            "build_trading_calendar",
            "spark_clean_adjust",
            "quality_checks_staging",
            "init_warehouse",
            "load_duckdb",
            "update_metadata",
        ]
        for upstream, downstream in zip(chain, chain[1:]):
            self.assertIn(upstream, tasks[downstream].upstream_task_ids)

    def test_failure_callback_status_routing(self):
        self.assertEqual(self.module._failure_status({"exception": RuntimeError("exit code 2")}), "blocked")
        self.assertEqual(self.module._failure_status({"exception": RuntimeError("network timeout")}), "failed")

    def test_variant_parameter_and_logical_date_templates(self):
        source = (ROOT / "dags" / "pairlake_daily.py").read_text(encoding="utf-8")
        self.assertIn('"variant": "yf_raw_survivors"', source)
        self.assertIn("--date {{ ds }}", source)
        self.assertIn("--variant {{ params.variant }}", source)
        tasks = {
            value.task_id: value
            for value in vars(self.module).values()
            if isinstance(value, _DummyOperator)
        }
        self.assertIn("--start {{ macros.ds_add(ds, -7) }} --end {{ ds }}",
                      tasks["load_duckdb"].kwargs["bash_command"])

    def test_weekly_screening_and_daily_analysis_commands_use_separate_windows(self):
        tasks = {
            value.task_id: value
            for value in vars(self.module).values()
            if isinstance(value, _DummyOperator)
        }
        screening = tasks["spark_pair_screening"].kwargs["bash_command"]
        daily = tasks["spark_signals_backtest"].kwargs["bash_command"]
        self.assertIn("pair_candidates.py", screening)
        self.assertIn("pair_cointegration.py", screening)
        self.assertIn("task_ids='select_weekly_window'", screening)
        self.assertIn("task_ids='resolve_formation_window'", daily)
        self.assertIn("--test-start {{ ds }} --test-end {{ ds }}", daily)
        finalizer = tasks["finalize_pair_funnel"].kwargs["bash_command"]
        self.assertIn("finalize_pair_funnel.py", finalizer)
        self.assertIn("--test-start {{ ds }} --test-end {{ ds }}", finalizer)

    def test_retry_callback_waits_for_final_attempt(self):
        class Task:
            max_tries = 2

        class TaskInstance:
            task = Task()
            try_number = 1

        context = {"task_instance": TaskInstance()}
        self.assertFalse(self.module._should_record_final_failure(context))

        context["task_instance"].try_number = 3
        self.assertTrue(self.module._should_record_final_failure(context))


if __name__ == "__main__":
    unittest.main()
