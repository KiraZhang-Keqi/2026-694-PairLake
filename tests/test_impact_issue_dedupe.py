"""#69: dq/impact.py counts each DQ problem once, however often a job was rerun over the same window.

    docker compose -f infra/docker-compose.yml exec -T airflow-scheduler python - -v < tests/test_impact_issue_dedupe.py
"""
import datetime as dt
import unittest

try:
    import pandas as pd
except ImportError:  # host without pandas
    pd = None

D = dt.date


def row(result_id, ticker="FRCB", check="universe_filter", variant="yf_clean_survivors", d0=D(2022, 1, 3),
        d1=D(2024, 12, 31), dataset="staging.prices"):
    return {"result_id": result_id, "variant_id": variant, "check_name": check, "ticker": ticker,
            "date_from": d0, "date_to": d1, "dataset_id": dataset}


@unittest.skipIf(pd is None, "requires pandas (run in the airflow-scheduler container)")
class LatestPerIssueTests(unittest.TestCase):
    def setUp(self):
        from dq.impact import ISSUE_COLS, latest_per_issue
        self.cols, self.f = ISSUE_COLS, latest_per_issue

    def test_rerun_of_the_same_window_counts_once_and_keeps_the_latest(self):
        out = self.f(pd.DataFrame([row(277), row(965), row(278, ticker="SBNY"), row(966, ticker="SBNY")]))
        self.assertEqual(sorted(out.result_id), [965, 966])
        self.assertEqual(list(out.columns), self.cols)

    def test_different_problems_are_all_kept(self):
        rows = [row(1), row(2, ticker="SBNY"), row(3, check="price_jump"), row(4, variant="yf_clean_pit"),
                row(5, d0=D(2023, 1, 3)), row(6, dataset="processed.prices")]
        self.assertEqual(len(self.f(pd.DataFrame(rows))), 6)

    def test_raw_checks_without_variant_dedupe_too(self):
        out = self.f(pd.DataFrame([row(10, variant=None, check="price_jump"), row(11, variant=None, check="price_jump")]))
        self.assertEqual(list(out.result_id), [11])

    def test_empty_input(self):
        out = self.f(pd.DataFrame(columns=self.cols + ["dataset_id"]))
        self.assertTrue(out.empty)
        self.assertEqual(list(out.columns), self.cols)


if __name__ == "__main__":
    unittest.main()
