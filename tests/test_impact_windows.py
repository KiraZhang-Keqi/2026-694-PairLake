"""#69 / #9: dq.impact.compute with a pair screened in two formation windows.

Each window gets its own impact row (formation_end), compared with that window's own backtest: the first test period
after its formation end, not a later window's backtest that also starts after it.

Runs on an in-memory DuckDB (no MinIO, no PostgreSQL):
    docker compose -f infra/docker-compose.yml exec -T airflow-scheduler python - -v < tests/test_impact_windows.py
"""
import datetime as dt
import unittest

try:
    import duckdb
    import pandas as pd
except ImportError as exc:  # host without the warehouse dependencies
    duckdb = None
    IMPORT_ERROR = exc

D = dt.date
W1, W2 = D(2022, 12, 30), D(2024, 6, 28)   # formation ends
T1, T2 = D(2023, 1, 3), D(2024, 7, 1)      # test starts


def key(d):
    return int(d.strftime("%Y%m%d"))


@unittest.skipIf(duckdb is None, "requires duckdb + pandas (run in the airflow-scheduler container)")
class ImpactWindowTests(unittest.TestCase):
    def setUp(self):
        from dq import impact
        self.impact = impact
        con = self.con = duckdb.connect(":memory:")
        days = pd.DataFrame({"date": pd.bdate_range("2022-01-03", "2024-12-31").date})
        days["date_key"] = days.date.map(key)
        days["is_trading_day"] = True
        con.register("days", days)
        con.execute("CREATE TABLE dim_date AS SELECT * FROM days")
        con.execute("CREATE TABLE dim_variant AS SELECT * FROM (VALUES (1, 'before'), (2, 'after')) t(variant_key, variant_id)")
        con.execute("""CREATE TABLE fact_pair_funnel AS SELECT * FROM (VALUES
            (1, 'A:B', DATE '2022-01-03', ?, 'traded'), (2, 'A:B', DATE '2022-01-03', ?, 'traded'),
            (1, 'A:B', DATE '2023-06-01', ?, 'traded'), (2, 'A:B', DATE '2023-06-01', ?, 'traded'))
            t(variant_key, pair_id, formation_start, formation_end_key, stage_reached)""",
                    [key(W1), key(W1), key(W2), key(W2)])
        p = impact.DEFAULT_PARAM
        con.execute(f"""CREATE TABLE fact_backtest_result AS SELECT * FROM (VALUES
            (1, 'A:B', '{p}', ?, DATE '2024-12-31',  1.0), (2, 'A:B', '{p}', ?, DATE '2024-12-31',  1.0),
            (1, 'A:B', '{p}', ?, DATE '2024-12-31',  0.5), (2, 'A:B', '{p}', ?, DATE '2024-12-31', -0.5))
            t(variant_key, pair_id, param_set_id, test_start_key, test_end, sharpe)""",
                    [key(T1), key(T1), key(T2), key(T2)])

    def compute(self, date_from, date_to):
        issues = pd.DataFrame([{"result_id": 7, "variant_id": None, "check_name": "price_jump", "ticker": "A",
                                "date_from": date_from, "date_to": date_to}])
        df = self.impact.compute(self.con, issues, "before", "after")
        df["formation_end"] = pd.to_datetime(df.formation_end).dt.date
        return df.sort_values("formation_end").reset_index(drop=True)

    def test_one_row_per_window_with_its_own_backtest(self):
        df = self.compute(D(2022, 3, 1), D(2024, 3, 1))   # inside both formation windows
        self.assertEqual(df.formation_end.tolist(), [W1, W2])
        self.assertEqual(list(df.columns), self.impact.IMPACT_COLS)
        w1, w2 = df.iloc[0], df.iloc[1]
        self.assertEqual((w1.sharpe_before, w1.sharpe_after, bool(w1.verdict_changed)), (1.0, 1.0, False),
                         "window 1 must use its own backtest, not window 2's")
        self.assertEqual((w2.sharpe_before, w2.sharpe_after, bool(w2.verdict_changed)), (0.5, -0.5, True))
        self.assertEqual(set(df.stage_affected), {"screening"})

    def test_issue_in_one_window_only(self):
        df = self.compute(D(2024, 6, 10), D(2024, 6, 10))  # only window 2's formation (and window 1's test)
        self.assertEqual(df.formation_end.tolist(), [W1, W2])
        self.assertEqual(df.stage_affected.tolist(), ["trading", "screening"])
        df = self.compute(D(2022, 5, 2), D(2022, 5, 2))    # only window 1
        self.assertEqual(df.formation_end.tolist(), [W1])


if __name__ == "__main__":
    unittest.main()
