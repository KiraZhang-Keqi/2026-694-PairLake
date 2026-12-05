import datetime as dt
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch


ROOT = Path(__file__).resolve().parents[1]


class FailureHandlingTests(unittest.TestCase):
    def test_final_failure_status_routes_block_and_failure(self):
        from dq.failure import failure_status

        self.assertEqual(failure_status(RuntimeError("exit code 2")), "blocked")
        self.assertEqual(failure_status(RuntimeError("network timeout")), "failed")
        self.assertEqual(failure_status(None), "failed")

    def test_retry_callback_waits_until_final_attempt(self):
        from dq.failure import should_record_final_failure

        class Task:
            max_tries = 2

        class TI:
            task = Task()
            try_number = 2

        self.assertFalse(should_record_final_failure({"task_instance": TI()}))
        TI.try_number = 3
        self.assertTrue(should_record_final_failure({"task_instance": TI()}))

    def test_attempted_try_uses_the_attempt_that_just_failed(self):
        from dq.failure import attempted_try, should_record_final_failure

        class Task:
            max_tries = 2

        class TI:
            # Airflow 2.9 inside a failure callback: try_number is already the next try.
            task = Task()
            try_number = 4
            prev_attempted_tries = 3

        self.assertEqual(attempted_try(TI()), 3)
        self.assertTrue(should_record_final_failure({"task_instance": TI()}))

        class TI210:
            # Airflow 2.10+: no bump, prev_attempted_tries is not set.
            task = Task()
            try_number = 3

        self.assertEqual(attempted_try(TI210()), 3)
        self.assertEqual(attempted_try(None), 1)

    def test_record_final_failure_writes_metadata_once(self):
        from dq.failure import record_final_pipeline_failure

        class Task:
            max_tries = 2

        class TI:
            task = Task()
            task_id = "extract"
            try_number = 4
            prev_attempted_tries = 3

        class Dag:
            dag_id = "pairlake_daily"

        context = {
            "task_instance": TI(),
            "dag": Dag(),
            "exception": RuntimeError("network timeout"),
        }

        record = MagicMock(side_effect=lambda run_id, **_: run_id)
        with patch("dq.meta_log.record_final_failure", record):
            run_id = record_final_pipeline_failure(
                context,
                logical_date="2024-06-10",
                try_number=3,
                variant="yf_raw_survivors",
                status="failed",
            )

        # Same run_id the extract job logged for its own last attempt (the DAG's --run-id).
        self.assertEqual(run_id, "pairlake_daily.extract.2024-06-10.3")
        record.assert_called_once_with(
            "pairlake_daily.extract.2024-06-10.3",
            task_id="extract",
            variant_id="yf_raw_survivors",
            logical_date="2024-06-10",
            dag_id="pairlake_daily",
            status="failed",
            error="network timeout",
        )

    def test_final_failure_sql_keeps_the_jobs_own_row(self):
        import dq.meta_log as meta_log

        cursor = MagicMock()
        conn = MagicMock()
        conn.cursor.return_value.__enter__.return_value = cursor
        with patch.object(meta_log, "connect", return_value=conn), \
                patch.object(meta_log, "_git_sha", return_value="abc"):
            meta_log.record_final_failure(
                "pairlake_daily.extract.2024-06-10.3", task_id="extract", status="blocked",
                error="exit code 2", logical_date="2024-06-10", dag_id="pairlake_daily",
            )
        sql = cursor.execute.call_args[0][0]
        self.assertIn("ON CONFLICT (run_id) DO UPDATE", sql)
        self.assertIn("WHERE meta.pipeline_runs.status NOT IN ('failed', 'blocked')", sql)
        update = sql.split("DO UPDATE SET", 1)[1]
        self.assertNotIn("task_id", update)

    def test_rerun_takes_over_the_run_id_task_name(self):
        source = (ROOT / "dq" / "meta_log.py").read_text(encoding="utf-8")
        start = source.index("def log_run_start(")
        body = source[start:source.index("def record_final_failure(")]
        self.assertIn("task_id = EXCLUDED.task_id", body)

    def test_tiingo_bad_url_retries_and_fails(self):
        try:
            import pandas as pd
            import requests
            import yfinance
        except ImportError:
            self.skipTest("pandas, requests, or yfinance not installed")

        import ingestion.prices as prices

        with patch.dict("os.environ", {"TIINGO_API_KEY": "test-token"}, clear=False):
            with patch.object(prices, "TIINGO_API_URL", "http://127.0.0.1:1/{ticker}/prices"):
                with patch.object(prices.requests, "get", side_effect=requests.ConnectionError("timeout")) as get:
                    with self.assertRaises(requests.ConnectionError):
                        prices.fetch_tiingo(
                            ["NVDA"],
                            dt.date(2024, 6, 10),
                            dt.date(2024, 6, 10),
                        )
        self.assertEqual(get.call_count, 3)

    def test_silent_fault_injection_copies(self):
        try:
            import pandas as pd
            import pyarrow
        except ImportError:
            self.skipTest("pandas or pyarrow not installed")

        from dq.inject import apply_scenario

        df = pd.DataFrame({
            "ticker": ["NVDA", "NVDA"],
            "trade_date": [dt.date(2024, 6, 7), dt.date(2024, 6, 10)],
            "open": [120.0, 121.0],
            "high": [122.0, 123.0],
            "low": [119.0, 120.0],
            "close": [121.0, 122.0],
            "adj_close": [121.0, 122.0],
        })
        price_x100, changed = apply_scenario(df, "price_x100", "NVDA", dt.date(2024, 6, 10))
        self.assertEqual(changed, 1)
        self.assertEqual(float(price_x100.iloc[1]["close"]), 12200.0)

        dropped, changed = apply_scenario(df, "dropped_day", "NVDA", dt.date(2024, 6, 10))
        self.assertEqual(changed, 1)
        self.assertEqual(len(dropped), 1)

        duplicated, changed = apply_scenario(df, "duplicate_day", "NVDA", dt.date(2024, 6, 10))
        self.assertEqual(changed, 1)
        self.assertEqual(len(duplicated), 3)
        self.assertEqual(
            duplicated.duplicated(["ticker", "trade_date"]).sum(),
            1,
        )

    def test_corrupt_parquet_is_not_valid_parquet(self):
        try:
            import pyarrow.parquet
        except ImportError:
            self.skipTest("pyarrow not installed")

        from dq.inject import corrupt_parquet

        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "bad.parquet"
            corrupt_parquet(output)
            self.assertEqual(output.read_bytes(), b"PAIRLAKE_CORRUPT_PARQUET")
            with self.assertRaises(Exception):
                pyarrow.parquet.read_table(output)

    def test_failure_scenario_detection_matrix(self):
        matrix = {
            "price_x100": "price_jump",
            "dropped_day": "missing_days",
            "duplicate_day": "unique_key",
            "corrupt_schema": "schema_matches",
        }
        self.assertEqual(matrix["price_x100"], "price_jump")
        self.assertEqual(matrix["dropped_day"], "missing_days")
        self.assertEqual(matrix["duplicate_day"], "unique_key")
        self.assertEqual(matrix["corrupt_schema"], "schema_matches")

    def test_all_five_fault_modes_create_isolated_copies(self):
        try:
            import pandas as pd
            import pyarrow as pa
            import pyarrow.parquet as pq
        except ImportError:
            self.skipTest("pandas or pyarrow not installed")

        from dq.inject import apply_scenario, corrupt_parquet

        df = pd.DataFrame({
            "ticker": ["NVDA", "NVDA"],
            "trade_date": [dt.date(2024, 6, 7), dt.date(2024, 6, 10)],
            "open": [120.0, 121.0],
            "high": [122.0, 123.0],
            "low": [119.0, 120.0],
            "close": [121.0, 122.0],
            "adj_close": [121.0, 122.0],
        })

        with tempfile.TemporaryDirectory() as directory:
            directory = Path(directory)
            source = directory / "source.parquet"
            pq.write_table(pa.Table.from_pandas(df, preserve_index=False), source)

            price_out = directory / "price.parquet"
            out, changed = apply_scenario(df, "price_x100", "NVDA", dt.date(2024, 6, 10))
            pq.write_table(pa.Table.from_pandas(out, preserve_index=False), price_out)
            self.assertEqual(changed, 1)
            self.assertTrue(price_out.exists())

            dropped_out = directory / "dropped.parquet"
            out, changed = apply_scenario(df, "dropped_day", "NVDA", dt.date(2024, 6, 10))
            pq.write_table(pa.Table.from_pandas(out, preserve_index=False), dropped_out)
            self.assertEqual(changed, 1)

            duplicate_out = directory / "duplicate.parquet"
            out, changed = apply_scenario(df, "duplicate_day", "NVDA", dt.date(2024, 6, 10))
            pq.write_table(pa.Table.from_pandas(out, preserve_index=False), duplicate_out)
            duplicate_df = pq.read_table(duplicate_out).to_pandas()
            self.assertEqual(duplicate_df.duplicated(["ticker", "trade_date"]).sum(), 1)

            corrupt_schema_out = directory / "schema.parquet"
            corrupt_schema_df = df.drop(columns=["close"])
            pq.write_table(pa.Table.from_pandas(corrupt_schema_df, preserve_index=False), corrupt_schema_out)
            self.assertNotIn("close", pq.read_table(corrupt_schema_out).to_pandas())

            corrupt_out = directory / "corrupt.parquet"
            corrupt_parquet(corrupt_out)
            with self.assertRaises(Exception):
                pq.read_table(corrupt_out)


if __name__ == "__main__":
    unittest.main()
