import ast
import sys
import types
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]


class _DummyOperator:
    def __init__(self, task_id, **kwargs):
        self.task_id = task_id
        self.kwargs = kwargs

    def __rshift__(self, other):
        if hasattr(self, "_dag_test_downstream"):
            self._dag_test_downstream.append(other)
        else:
            self._dag_test_downstream = [other]
        return other

    def __rrshift__(self, other):
        if isinstance(other, list):
            for operator in other:
                operator._dag_test_downstream = [self]
        else:
            other._dag_test_downstream = [self]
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
    sys.modules["airflow"] = airflow
    sys.modules["airflow.operators"] = operators
    sys.modules["airflow.operators.bash"] = bash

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
        source = (ROOT / "dags" / "pairlake_daily.py").read_text(encoding="utf-8")
        tree = ast.parse(source)
        task_keyword_sets = [
            node.keywords
            for node in ast.walk(tree)
            if isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id == "BashOperator"
        ]
        task_id_strings = set()
        for keyword_set in task_keyword_sets:
            for keyword in keyword_set:
                if keyword.arg == "task_id" and isinstance(keyword.value, ast.Constant):
                    task_id_strings.add(keyword.value.value)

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
        }.issubset(task_id_strings))

        chain = [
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
        ]
        text = (ROOT / "dags" / "pairlake_daily.py").read_text(encoding="utf-8")
        self.assertIn(
            "register_variants\n"
            "        >> [extract_securities, extract_corporate_actions]\n"
            "        >> extract\n"
            "        >> validate_schema\n"
            "        >> quality_checks_raw\n"
            "        >> build_trading_calendar\n"
            "        >> spark_clean_adjust\n"
            "        >> quality_checks_staging\n"
            "        >> init_warehouse\n"
            "        >> load_duckdb\n"
            "        >> update_metadata",
            text,
        )

    def test_failure_callback_status_routing(self):
        self.assertEqual(self.module._failure_status({"exception": RuntimeError("exit code 2")}), "blocked")
        self.assertEqual(self.module._failure_status({"exception": RuntimeError("network timeout")}), "failed")

    def test_variant_parameter_and_logical_date_templates(self):
        source = (ROOT / "dags" / "pairlake_daily.py").read_text(encoding="utf-8")
        self.assertIn('"variant": "yf_raw_survivors"', source)
        self.assertIn("--date {{ ds }}", source)
        self.assertIn("--variant {{ params.variant }}", source)

    def test_load_covers_the_previous_trading_day(self):
        command = self.module.load_duckdb.kwargs["bash_command"]
        self.assertIn("--start {{ macros.ds_add(ds, -7) }} --end {{ ds }}", command)
        self.assertNotIn("--date", command)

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
