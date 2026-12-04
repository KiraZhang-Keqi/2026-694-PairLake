"""#48: summary_issue_list leaves out a blocked check that passed on a later attempt of the same task and day.

A blocked load writes nothing; the next attempt of the same run (<dag>.<task>.<ds>.<try>, same up to <try>) that
passes wrote that window, so the failure is resolved. A pass of another day or a failure that was not a block stays.

Runs on an in-memory DuckDB (no MinIO, no PostgreSQL):
    docker compose -f infra/docker-compose.yml exec -T airflow-scheduler python - -v < tests/test_issue_list_resolved.py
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
LOAD = "manual.load_prices__v.2024-06-10"


def row(result_id, run_id, passed, check="security_resolved", action="block", ticker="NVDA", day=D(2024, 6, 10)):
    return {"result_id": result_id, "run_id": run_id, "variant_id": "v", "dataset_id": "wh.fact_daily_price",
            "check_name": check, "severity": "critical" if action == "block" else "major", "action": action,
            "passed": passed, "rows_checked": 186, "rows_failed": 0 if passed else 1,
            "ticker": None if passed else ticker, "date_from": None if passed else day,
            "date_to": None if passed else day, "detail": None, "quarantine_path": None,
            "checked_at": dt.datetime(2026, 11, 18, 1, result_id)}


@unittest.skipIf(duckdb is None, "requires duckdb + pandas (run in the airflow-scheduler container)")
class IssueListResolvedTests(unittest.TestCase):
    def issues(self, rows):
        from warehouse import refresh_summaries
        con = duckdb.connect(":memory:")
        refresh_summaries.apply_ddl(con)
        refresh_summaries.ensure_meta_tables(con)
        con.register("rows", pd.DataFrame(rows))
        con.execute("INSERT INTO meta_dq_check_results BY NAME SELECT * FROM rows")
        refresh_summaries.refresh(con, "test")
        return con.execute("SELECT issue_id FROM summary_issue_list ORDER BY 1").fetchall()

    def test_blocked_then_retry_passes_is_resolved(self):
        self.assertEqual(self.issues([row(1, f"{LOAD}.1", False), row(2, f"{LOAD}.2", True)]), [])

    def test_blocked_without_a_passing_retry_stays(self):
        self.assertEqual(self.issues([row(1, f"{LOAD}.1", False)]), [(1,)])
        # a pass of another day (another run key) does not cover this window
        self.assertEqual(self.issues([row(1, f"{LOAD}.1", False),
                                      row(2, "manual.load_prices__v.2024-06-30.1", True)]), [(1,)])
        # a pass before the failure does not resolve it
        self.assertEqual(self.issues([row(1, f"{LOAD}.1", True), row(2, f"{LOAD}.2", False)]), [(2,)])

    def test_non_blocking_failure_stays_after_a_pass(self):
        rows = [row(1, f"{LOAD}.1", False, check="price_jump", action="warn"),
                row(2, f"{LOAD}.2", True, check="price_jump", action="warn")]
        self.assertEqual(self.issues(rows), [(1,)])


if __name__ == "__main__":
    unittest.main()
