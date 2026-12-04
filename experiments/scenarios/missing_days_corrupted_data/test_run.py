"""Focused tests for scenario orchestration and impact persistence."""

import io
import subprocess
import tempfile
import unittest
from unittest.mock import MagicMock, call, patch

import pandas as pd

from experiments.scenarios.missing_days_corrupted_data import run
from dags import pairlake_issue74
from dq.runner import empty_summary, print_summary
from spark_jobs import adjust_prices, clean_prices
from spark_jobs.common import job, spark as spark_module


class ScenarioTest(unittest.TestCase):
    def test_dag_runs_scenario_in_a_separate_process_and_propagates_failure(self):
        params = {
            "formation_start": "2024-05-01", "formation_end": "2024-05-22",
            "test_start": "2024-05-23", "test_end": "2024-05-31",
            "spike_date": "2024-05-14", "ticker": "AAPL",
            "drop_dates": ["2024-05-08", "2024-05-22"],
        }
        with patch.object(pairlake_issue74.subprocess, "run") as process:
            pairlake_issue74.run_scenario(params=params)
        command = process.call_args.args[0]
        self.assertEqual(command[1:3], ["-m", "experiments.scenarios.missing_days_corrupted_data.run"])
        self.assertEqual(command.count("--drop-date"), 2)
        self.assertTrue(process.call_args.kwargs["check"])
        with patch.object(pairlake_issue74.subprocess, "run",
                          side_effect=subprocess.CalledProcessError(1, ["scenario"])):
            with self.assertRaises(subprocess.CalledProcessError):
                pairlake_issue74.run_scenario(params=params)

    def test_spark_failure_metadata_keeps_the_exception_message(self):
        class SparkFailure(Exception):
            def __repr__(self):
                return "SparkFailure()"

        args = MagicMock()
        args.variant = None
        args.run_id = None
        spark = MagicMock()
        with patch.object(job, "window", return_value=("2024-05-01", "2024-05-31")), \
                patch.object(job.meta_log, "log_run_start", return_value="run"), \
                patch.object(job.meta_log, "log_run_end") as end, \
                patch.object(spark_module, "get_spark", return_value=spark), \
                patch("sys.stderr", new_callable=io.StringIO):
            self.assertEqual(job.run("test", args, MagicMock(
                side_effect=SparkFailure("issue74-corrupt.parquet cannot be read"))), 1)
        end.assert_called_once_with("run", status="failed",
                                    error="SparkFailure: issue74-corrupt.parquet cannot be read")

    def test_checks_cannot_be_disabled_on_shared_or_traversal_paths(self):
        for module in (adjust_prices, clean_prices):
            for path in ("s3a://lake", "s3a://lake/tmp/../processed"):
                with self.subTest(module=module.__name__, path=path), \
                        patch.object(module, "LAKE", path), \
                        patch("sys.stderr", new_callable=io.StringIO), \
                        self.assertRaises(SystemExit) as exc:
                    module.main(["--variant", "v", "--date", "2024-05-01", "--disable-dq"])
                self.assertEqual(exc.exception.code, 2)

    def test_disabled_check_summary_can_be_reported(self):
        with patch("sys.stdout", new_callable=io.StringIO) as output:
            print_summary(empty_summary(12))
        self.assertIn("rows_in=12 quarantined=0 fixed=0", output.getvalue())

    def test_unchecked_failure_requires_corrupt_file_evidence(self):
        connection = MagicMock()
        cursor = connection.cursor.return_value.__enter__.return_value
        cursor.fetchone.return_value = ("failed", "different error")
        with patch.object(run, "run_module", side_effect=subprocess.CalledProcessError(1, ["clean"])), \
                patch.object(run.meta_log, "connect", return_value=connection):
            with self.assertRaisesRegex(RuntimeError, "other than the corrupt file"):
                run.run_unchecked_corrupt({}, "v", "2024-05-01", "2024-05-31")
            cursor.fetchone.return_value = ("failed", "issue74-corrupt.parquet cannot be read")
            self.assertEqual(run.run_unchecked_corrupt({}, "v", "2024-05-01", "2024-05-31"),
                             "issue74.unchecked_corrupt.2024-05-31.1")

    def test_raw_validation_uses_each_isolated_ingestion(self):
        fs = MagicMock()
        fs.glob.return_value = [
            "lake/tmp/issue74_test/baseline/raw/prices/source=yfinance/dt=2024-05-01/a.parquet",
            "lake/tmp/issue74_test/baseline/raw/prices/source=yfinance/dt=2024-05-02/b.parquet",
        ]
        with patch.object(run, "read_tickers", return_value=["AAPL"]), \
                patch.object(run.meta_log, "log_run_start", side_effect=["s1", "q1", "s2", "q2"]), \
                patch.object(run.meta_log, "log_run_end") as end, \
                patch.object(run, "schema_stage", return_value=(2, 0)) as schema, \
                patch.object(run, "quality_stage", return_value=(2, 0)) as quality:
            run.validate_raw(fs, "lake/tmp/issue74_test", "baseline")
        self.assertEqual(schema.call_count, 2)
        self.assertEqual(quality.call_count, 2)
        self.assertEqual(end.call_count, 4)
        quarantine = schema.call_args_list[0].args[4]
        self.assertIn("lake/tmp/issue74_test/baseline/quarantine", quarantine(MagicMock(name="check")))

    def test_runs_three_variants_and_reuses_one_pair_grid(self):
        ids = {"clean": "clean_id", "unchecked": "unchecked_id", "checked": "checked_id"}
        argv = [
            "--formation-start", "2024-05-01", "--formation-end", "2024-05-22",
            "--test-start", "2024-05-23", "--test-end", "2024-05-31",
            "--spike-date", "2024-05-14", "--drop-date", "2024-05-08", "--ticker", "AAPL",
        ]
        with tempfile.TemporaryDirectory() as output, \
                patch.object(run.uuid, "uuid4", return_value=MagicMock(hex="123456789abc")), \
                patch.object(run.tempfile, "mkdtemp", return_value=output), \
                patch.object(run, "s3", return_value=MagicMock()), \
                patch.object(run, "create_metadata_database"), \
                patch.object(run, "make_registry", return_value=ids), \
                patch.object(run, "prepare_inputs", return_value=("isolated_corrupt", {})), \
                patch.object(run, "run_unchecked_corrupt", return_value="failed_run") as unchecked, \
                patch.object(run, "validate_and_recover_corrupt", return_value="blocked_run") as recover, \
                patch.object(run, "validate_raw") as raw, \
                patch.object(run, "run_module") as module, \
                patch.object(run, "_copy_tree"), \
                patch.object(run, "save_comparison", return_value=1), \
                patch.object(run, "save_impacts", return_value=2):
            run.main(argv)
        unchecked.assert_called_once()
        recover.assert_called_once()
        self.assertEqual(raw.call_count, 2)
        staging = [c for c in module.call_args_list if c.args[0] == "spark_jobs.clean_prices"]
        self.assertEqual(len(staging), 3)
        self.assertNotIn("--disable-dq", staging[0].args[1])
        self.assertIn("--disable-dq", staging[1].args[1])
        self.assertNotIn("--disable-dq", staging[2].args[1])
        pair_calls = [c for c in module.call_args_list if c.args[0] == "spark_jobs.pair_variants"]
        self.assertEqual(len(pair_calls), 1)
        pair_args = pair_calls[0].args[1]
        self.assertEqual(pair_args[pair_args.index("--formation-start") + 1], "2024-05-01")
        self.assertEqual(pair_args[pair_args.index("--test-end") + 1], "2024-05-31")
        self.assertNotIn("--min-observations", pair_args)

    def test_impacts_are_written_for_both_comparisons(self):
        import duckdb

        ids = {"clean": "clean_id", "unchecked": "unchecked_id", "checked": "checked_id"}
        con = MagicMock()
        issues = MagicMock()
        computed = [MagicMock(), MagicMock()]
        with patch.object(duckdb, "connect", return_value=con), \
                patch.object(run.meta_log, "log_run_start", return_value="impact_run"), \
                patch.object(run.meta_log, "log_run_end") as end, \
                patch.object(run.impact, "fetch_issues", return_value=issues), \
                patch.object(run.impact, "compute", side_effect=computed) as compute, \
                patch.object(run.impact, "write", side_effect=[2, 3]) as write:
            issues.__len__.return_value = 4
            self.assertEqual(run.save_impacts("isolated.duckdb", ids), 5)
        self.assertEqual(compute.call_args_list, [
            call(con, issues, "checked_id", "unchecked_id", checks=("price_jump", "missing_days")),
            call(con, issues, "checked_id", "clean_id", checks=("price_jump", "missing_days")),
        ])
        self.assertEqual(write.call_args_list, [
            call(run.meta_log, computed[0], "checked_id", "unchecked_id", "impact_run"),
            call(run.meta_log, computed[1], "checked_id", "clean_id", "impact_run"),
        ])
        end.assert_called_once_with("impact_run", rows_in=4, rows_out=5, rows_quarantined=0)
        con.close.assert_called_once()

    def test_comparison_includes_metrics_and_pairwise_flips(self):
        class Capture(io.StringIO):
            def __exit__(self, *_):
                return False

        ids = {"clean": "clean_id", "unchecked": "unchecked_id", "checked": "checked_id"}
        records = [
            {"variant_id": vid, "pair_id": "A:B", "param_set_id": run.DEFAULT_PARAM,
             "verdict": verdict, "sharpe": 1.0, "total_return": 0.1, "n_trades": 2,
             "present_in_variant": True}
            for vid, verdict in (("clean_id", "traded"), ("unchecked_id", "corr_below_threshold"),
                                 ("checked_id", "traded"))
        ]
        table = MagicMock()
        table.to_pandas.return_value = pd.DataFrame(records)
        fs = MagicMock()
        fs.glob.return_value = ["comparison.parquet"]
        outputs = {}

        def capture(path, _mode):
            outputs[path] = Capture()
            return outputs[path]

        fs.open.side_effect = capture
        with patch.object(run.pq, "read_table", return_value=table):
            self.assertEqual(run.save_comparison(fs, "lake/tmp/test", ids), 1)
        result = pd.read_csv(io.StringIO(outputs["lake/tmp/test/analytics/pair_comparison.csv"].getvalue()))
        self.assertEqual(result.loc[0, "clean_n_trades"], 2)
        self.assertTrue(result.loc[0, "unchecked_vs_clean_flip"])
        self.assertTrue(result.loc[0, "checked_vs_unchecked_flip"])
        self.assertFalse(result.loc[0, "checked_vs_clean_flip"])


if __name__ == "__main__":
    unittest.main()
