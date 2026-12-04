import importlib.util
import sys
import types
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

ROOT = Path(__file__).resolve().parents[1]
_ACTIVE_DAG = None


class _DummyOperator:
    def __init__(self, task_id, **kwargs):
        self.task_id = task_id
        self.kwargs = kwargs
        self.upstream_task_ids = set()
        self.downstream_task_ids = set()
        if _ACTIVE_DAG is not None:
            _ACTIVE_DAG.tasks[task_id] = self

    def __rshift__(self, other):
        targets = other if isinstance(other, list) else [other]
        for target in targets:
            target.upstream_task_ids.add(self.task_id)
            self.downstream_task_ids.add(target.task_id)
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
        self.tasks = {}

    def __enter__(self):
        global _ACTIVE_DAG
        _ACTIVE_DAG = self
        return self

    def __exit__(self, exc_type, exc, tb):
        global _ACTIVE_DAG
        _ACTIVE_DAG = None
        return False


class _DummyParam:
    def __init__(self, default, **kwargs):
        self.default = default
        self.kwargs = kwargs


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
    models = types.ModuleType("airflow.models")
    param = types.ModuleType("airflow.models.param")
    param.Param = _DummyParam

    sys.modules.update({
        "airflow": airflow,
        "airflow.operators": operators,
        "airflow.operators.bash": bash,
        "airflow.operators.empty": empty,
        "airflow.operators.python": python,
        "airflow.utils": utils,
        "airflow.utils.trigger_rule": trigger_rule,
        "airflow.models": models,
        "airflow.models.param": param,
    })
    for path in (str(ROOT), str(ROOT / "dags")):
        if path not in sys.path:
            sys.path.insert(0, path)

    spec = importlib.util.spec_from_file_location(
        "pairlake_variants_dag_test", ROOT / "dags" / "pairlake_variants.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class PairLakeVariantsDagTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.module = load_dag_module()

    def test_manual_dag_loads_each_variant_before_impact(self):
        from spark_jobs.pair_variants import registered_variants

        configured = registered_variants(ROOT / "config" / "variants.yml")
        tasks = [
            value for value in self.module.dag.tasks.values()
        ]
        task_ids = [task.task_id for task in tasks]

        self.assertEqual(self.module.dag.dag_id, "pairlake_variants")
        self.assertIsNone(self.module.dag.kwargs["schedule"])
        self.assertFalse(self.module.dag.kwargs["catchup"])
        self.assertEqual(self.module.dag.kwargs["max_active_tasks"], 1)
        self.assertEqual(
            set(self.module.dag.kwargs["params"]),
            {"formation_start", "formation_end", "test_start", "test_end",
             "warmup_from_formation"},
        )
        self.assertTrue(all(
            self.module.dag.kwargs["params"][name].kwargs["format"] == "date"
            for name in ("formation_start", "formation_end", "test_start", "test_end")
        ))
        self.assertFalse(self.module.dag.kwargs["params"]["warmup_from_formation"].default)
        self.assertEqual(
            set(task_ids),
            {"register_variants", "init_warehouse", "dq_impact"} | {
                f"{prefix}_{variant_id}"
                for variant_id in configured
                for prefix in ("run_variant", "load_curated", "quality_checks_curated")
            },
        )
        self.assertIn(
            "python -m dq.meta_log register",
            self.module.dag.tasks["register_variants"].kwargs["bash_command"],
        )
        self.assertEqual(self.module.dag.tasks["init_warehouse"].upstream_task_ids, {"register_variants"})
        self.assertIn(
            "--tickers-file /opt/airflow/config/universe_milestone.csv",
            self.module.dag.tasks["init_warehouse"].kwargs["bash_command"],
        )
        for variant_id in configured:
            run = self.module.dag.tasks[f"run_variant_{variant_id}"]
            load = self.module.dag.tasks[f"load_curated_{variant_id}"]
            quality = self.module.dag.tasks[f"quality_checks_curated_{variant_id}"]
            self.assertEqual(run.upstream_task_ids, {"init_warehouse"})
            self.assertEqual(load.upstream_task_ids, {run.task_id})
            self.assertEqual(quality.upstream_task_ids, {load.task_id})
            self.assertIn(quality.task_id, self.module.dag.tasks["dq_impact"].upstream_task_ids)
            self.assertIn(f"--variant {variant_id}", load.kwargs["bash_command"])
            self.assertIn(
                ".{{ run_id }}.{{ ds }}.{{ ti.try_number }}'",
                load.kwargs["bash_command"],
            )
            for argument in ("formation-start", "formation-end", "test-start", "test-end"):
                self.assertIn(f"--{argument}", load.kwargs["bash_command"])
            self.assertIn(f"--variant {variant_id}", quality.kwargs["bash_command"])

    def test_each_variant_task_passes_its_variant_and_required_runner_arguments(self):
        from spark_jobs.pair_variants import registered_variants

        configured = registered_variants(ROOT / "config" / "variants.yml")
        tasks = {
            task.task_id: task
            for task in self.module.dag.tasks.values()
        }

        for variant_id in configured:
            task = tasks[f"run_variant_{variant_id}"]
            command = task.kwargs["bash_command"]
            self.assertIn("--variants-config /opt/airflow/config/variants.yml", command)
            self.assertIn(f"--variant {variant_id}", command)
            for argument in ("formation-start", "formation-end", "test-start", "test-end"):
                self.assertIn(f"--{argument} '{{{{ params.{argument.replace('-', '_')} }}}}'", command)
            self.assertIn("{% if params.warmup_from_formation %}--warmup-from-formation {% endif %}", command)
            self.assertIn(
                f"--run-id 'pairlake_variants.run_variant_{variant_id}.{{{{ run_id }}}}.{{{{ ds }}}}.{{{{ ti.try_number }}}}'",
                command,
            )
            self.assertIn("--log-meta", command)
            self.assertIn("--sector-csv /opt/airflow/config/universe_dev.csv", command)
            self.assertIn("--unmapped-ticker-policy permissive", command)
            self.assertIn("--prices-root s3a://lake/processed/prices", command)
            self.assertIn("--curated-root s3a://lake/curated", command)
            self.assertEqual(task.kwargs["cwd"], str(ROOT))
            self.assertEqual(task.kwargs["on_failure_callback"], self.module._variant_failure_callback)

    def test_failure_callback_uses_the_variant_from_task_id(self):
        callback = Mock()
        for prefix in ("run_variant", "load_curated", "quality_checks_curated"):
            task = types.SimpleNamespace(task_id=f"{prefix}_yf_clean_pit")
            context = {"task_instance": types.SimpleNamespace(task=task), "params": {"variant": "wrong"}}
            with patch.object(self.module, "pipeline_failure_callback", callback):
                self.module._variant_failure_callback(context)
            callback_context = callback.call_args.args[0]
            self.assertEqual(callback_context["params"]["variant"], "yf_clean_pit")


if __name__ == "__main__":
    unittest.main()
