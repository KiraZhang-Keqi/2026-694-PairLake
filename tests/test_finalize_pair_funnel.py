import sys
import types
import unittest
from unittest.mock import Mock, call, patch

from spark_jobs.finalize_pair_funnel import main, validate_windows


class FinalizePairFunnelTests(unittest.TestCase):
    def test_requires_test_window_after_formation_window(self):
        validate_windows("2023-01-02", "2023-12-29", "2024-01-02", "2024-01-02")
        with self.assertRaisesRegex(ValueError, "formation_start <= formation_end"):
            validate_windows("2023-01-02", "2024-01-02", "2024-01-02", "2024-01-02")

    def test_reads_daily_grid_outputs_and_publishes_final_pair_funnel(self):
        spark = Mock()
        final = Mock()
        final.count.return_value = 4
        read_window = Mock(side_effect=["intermediate", "signals", "backtests"])
        write_window = Mock(return_value="curated/pair_funnel/window")
        finalize = Mock(return_value=final)

        modules = {
            "spark_jobs.common.curated": types.ModuleType("spark_jobs.common.curated"),
            "spark_jobs.common.spark": types.ModuleType("spark_jobs.common.spark"),
            "spark_jobs.pair_variant_compare": types.ModuleType("spark_jobs.pair_variant_compare"),
        }
        modules["spark_jobs.common.curated"].read_window = read_window
        modules["spark_jobs.common.curated"].write_window = write_window
        modules["spark_jobs.common.spark"].get_spark = Mock(return_value=spark)
        modules["spark_jobs.pair_variant_compare"].finalize_funnel = finalize

        with patch.dict(sys.modules, modules):
            result = main([
                "--variant", "v1",
                "--formation-start", "2023-01-02",
                "--formation-end", "2023-12-29",
                "--test-start", "2024-01-02",
                "--test-end", "2024-01-02",
            ])

        self.assertIsNone(result)
        self.assertEqual(
            read_window.call_args_list,
            [
                call(spark, "s3a://lake/curated", "pair_funnel_cointegration",
                     "v1", "2023-01-02", "2023-12-29"),
                call(spark, "s3a://lake/curated", "signals",
                     "v1", "2024-01-02", "2024-01-02", suffix="grid"),
                call(spark, "s3a://lake/curated", "backtest",
                     "v1", "2024-01-02", "2024-01-02", suffix="grid"),
            ],
        )
        finalize.assert_called_once_with("intermediate", "signals", "backtests")
        write_window.assert_called_once_with(
            final, "s3a://lake/curated", "pair_funnel", "v1", "2023-01-02", "2023-12-29"
        )
        spark.stop.assert_called_once_with()


if __name__ == "__main__":
    unittest.main()
