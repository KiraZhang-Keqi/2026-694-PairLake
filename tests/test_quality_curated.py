import unittest

try:
    import duckdb
except ImportError:
    duckdb = None

from warehouse.common import apply_ddl
from warehouse.quality_curated import Blocked, run_checks


class _MetaLog:
    def __init__(self):
        self.checks = []

    def log_check(self, *args, **kwargs):
        self.checks.append((args, kwargs))


@unittest.skipIf(duckdb is None, "DuckDB is required")
class CuratedQualityTests(unittest.TestCase):
    def setUp(self):
        self.con = duckdb.connect(":memory:")
        apply_ddl(self.con)
        self.con.execute(
            """INSERT INTO dim_variant
               (variant_key, variant_id, source, cleaning_profile, split_adjust, gap_policy,
                ticker_mapping, dq_exclusions, universe_mode)
               VALUES (1, 'test_variant', 'yfinance', 'raw', false, 'none', false, false, 'full')"""
        )
        self.meta = _MetaLog()

    def tearDown(self):
        self.con.close()

    def _insert_signal(self, date_key):
        self.con.execute(
            """INSERT INTO fact_signal
               (variant_key, pair_id, param_set_id, date_key, price_a, price_b, spread, signal, position, run_id)
               VALUES (1, 'AAA:BBB', 'lb60_in2.0_out0.5', ?, 10, 11, 0.1, 'HOLD', 0, 'test')""",
            [date_key],
        )

    def test_post_load_quality_checks_log_each_curated_table_and_pass(self):
        self.con.execute(
            """INSERT INTO dim_date
               (date_key, date, year, quarter, month, day, day_of_week, is_trading_day, is_month_end)
               VALUES (20240610, '2024-06-10', 2024, 2, 6, 10, 1, true, false)"""
        )
        self._insert_signal(20240610)

        rows = run_checks(self.con, "test_variant", self.meta, "test-run")

        self.assertEqual(rows, 1)
        self.assertTrue(self.meta.checks)
        self.assertTrue(all(call[0][4] == "block" for call in self.meta.checks))
        self.assertTrue(all(call[0][5] is True for call in self.meta.checks))

    def test_unresolved_date_key_blocks_after_load(self):
        self._insert_signal(20240611)

        with self.assertRaisesRegex(Blocked, "fact_signal.date_resolved"):
            run_checks(self.con, "test_variant", self.meta, "test-run")

        failed_checks = [call for call in self.meta.checks if call[0][5] is False]
        self.assertEqual(len(failed_checks), 1)
        self.assertEqual(failed_checks[0][0][2], "date_resolved")


if __name__ == "__main__":
    unittest.main()
