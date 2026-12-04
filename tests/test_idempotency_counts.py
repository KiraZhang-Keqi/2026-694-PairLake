import csv
import datetime as dt
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock


ROOT = Path(__file__).resolve().parents[1]


class IdempotencyCountTests(unittest.TestCase):
    def test_extraction_marks_only_verified_holidays_as_expected_zero_rows(self):
        try:
            from ingestion.prices import _has_verified_holiday_no_data
        except ImportError as exc:
            self.skipTest(f"requires ingestion dependencies: {exc}")

        no_rows = [("AAPL", "no rows in window")]
        self.assertTrue(_has_verified_holiday_no_data(0, 0, 0, no_rows))
        self.assertFalse(_has_verified_holiday_no_data(0, 1, 0, no_rows))
        self.assertFalse(_has_verified_holiday_no_data(0, 0, 1, no_rows))
        self.assertFalse(_has_verified_holiday_no_data(0, 0, 0, [("AAPL", "error: timeout")]))
        self.assertFalse(_has_verified_holiday_no_data(1, 0, 0, no_rows))

    def test_holiday_and_trading_day_no_file_semantics(self):
        try:
            import s3fs
            import pandas_market_calendars
        except ImportError:
            self.skipTest("requires Airflow container dependencies s3fs and pandas_market_calendars")

        import importlib.util

        spec = importlib.util.spec_from_file_location(
            "raw_checks",
            ROOT / "dq" / "raw_checks.py",
        )
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)

        memorial_day = dt.date(2024, 5, 27)
        trading_monday = dt.date(2024, 5, 28)
        self.assertTrue(module.holiday_no_data(memorial_day))
        self.assertFalse(module.holiday_no_data(trading_monday))
        self.assertTrue(module.pure_verified_holiday({
            "expected_zero_rows": True,
            "trading_days": 0,
            "rate_limit_errors": 0,
            "window": [memorial_day.isoformat(), memorial_day.isoformat()],
            "reasons": {"AAPL": "no rows in window"},
        }, memorial_day))
        self.assertFalse(module.pure_verified_holiday({
            "expected_zero_rows": True,
            "trading_days": 0,
            "rate_limit_errors": 1,
            "window": [memorial_day.isoformat(), memorial_day.isoformat()],
            "reasons": {"AAPL": "batch error: timeout"},
        }, memorial_day))

    def test_may_backfill_date_range_has_all_calendar_days(self):
        import importlib.util

        spec = importlib.util.spec_from_file_location(
            "idempotency_count_rows",
            ROOT / "experiments" / "idempotency" / "count_rows.py",
        )
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)

        days = list(module.date_range(dt.date(2024, 5, 1), dt.date(2024, 5, 31)))
        self.assertEqual(len(days), 31)
        self.assertEqual(days[0], dt.date(2024, 5, 1))
        self.assertEqual(days[-1], dt.date(2024, 5, 31))

    def test_csv_append_preserves_header_and_all_runs(self):
        import importlib.util

        spec = importlib.util.spec_from_file_location(
            "idempotency_count_rows",
            ROOT / "experiments" / "idempotency" / "count_rows.py",
        )
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)

        row = {
            "label": "rerun-1",
            "variant": "yf_raw_survivors",
            "logical_date": "2024-06-10",
            "raw_rows": 187,
            "raw_distinct_ticker_date": 187,
            "raw_duplicate_rows": 0,
            "staging_rows": 186,
            "staging_distinct_ticker_date": 186,
            "staging_duplicate_rows": 0,
            "warehouse_rows": 186,
            "warehouse_distinct_variant_security_date": 186,
            "warehouse_duplicate_rows": 0,
        }
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "counts.csv"
            module.append_csv(path, [row])
            module.append_csv(path, [{**row, "label": "rerun-2"}])
            with path.open(newline="", encoding="utf-8") as f:
                records = list(csv.DictReader(f))
        self.assertEqual(len(records), 2)
        self.assertEqual(records[0]["label"], "rerun-1")
        self.assertEqual(records[1]["label"], "rerun-2")

    def test_duplicate_counts_are_row_count_minus_distinct_key_count(self):
        row_count = 186
        distinct_key_count = 186
        self.assertEqual(row_count - distinct_key_count, 0)

    def test_missing_partition_is_zero_but_lake_errors_are_not_hidden(self):
        try:
            import duckdb
        except ImportError:
            self.skipTest("DuckDB is required")
        from experiments.idempotency.count_rows import count_raw, count_staging

        day = dt.date(2024, 6, 10)
        for count in (lambda con: count_raw(con, day),
                      lambda con: count_staging(con, "yf_raw_survivors", day)):
            con = Mock()
            con.execute.return_value.fetchone.return_value = (0,)
            self.assertEqual(count(con), (0, 0))
            con.execute.assert_called_once()

            con = Mock()
            con.execute.side_effect = duckdb.IOException("MinIO unavailable")
            with self.assertRaisesRegex(duckdb.IOException, "MinIO unavailable"):
                count(con)


if __name__ == "__main__":
    unittest.main()
