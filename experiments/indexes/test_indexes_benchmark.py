import datetime as dt
import importlib.util
import json
import os
import sqlite3
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

import duckdb


spec = importlib.util.spec_from_file_location("indexes_bench", Path(__file__).with_name("bench.py"))
bench = importlib.util.module_from_spec(spec)
spec.loader.exec_module(bench)


class IndexBenchmarkTests(unittest.TestCase):
    def test_bounds_use_dates_across_month_year_and_leap_day(self):
        dates = [
            (20231229, dt.date(2023, 12, 29)),
            (20240102, dt.date(2024, 1, 2)),
            (20240129, dt.date(2024, 1, 29)),
            (20240227, dt.date(2024, 2, 27)),
            (20240229, dt.date(2024, 2, 29)),
        ]
        self.assertEqual(bench.date_bounds(dates, 30), (20231229, 20240102))
        self.assertEqual(bench.date_bounds(dates, 63), (20231229, 20240229))
        with self.assertRaises(ValueError):
            bench.date_bounds([], 30)

    def test_queries_resolve_ticker_as_of_fact_date(self):
        con = sqlite3.connect(":memory:")
        self.addCleanup(con.close)
        con.executescript("""
            CREATE TABLE dim_sector (sector_key INTEGER, sector_name TEXT);
            CREATE TABLE dim_security (security_key INTEGER, ticker TEXT, sector_key INTEGER,
                                       valid_from DATE, valid_to DATE);
            CREATE TABLE dim_date (date_key INTEGER, date DATE);
            CREATE TABLE fact_daily_price (variant_key INTEGER, security_key INTEGER, date_key INTEGER,
                                           close REAL, volume INTEGER);
            INSERT INTO dim_sector VALUES (1, 'Tech');
            INSERT INTO dim_security VALUES
                (1, 'OLD', 1, '2020-01-01', '2024-01-30'),
                (2, 'NEW', 1, '2024-01-31', '9999-12-31');
            INSERT INTO dim_date VALUES (20240130, '2024-01-30'), (20240131, '2024-01-31');
            INSERT INTO fact_daily_price VALUES
                (1, 1, 20240130, 10, 100),
                (1, 2, 20240131, 11, 200),
                (1, 1, 20240131, 12, 300),
                (2, 2, 20240131, 99, 900);
        """)

        def execute(query):
            _, _, sql, params = query
            return con.execute(sql.replace("%s", "?"), params).fetchall()

        queries = bench.get_queries("OLD", 1, 20240130, (20240130, 20240131), (20240130, 20240131))
        self.assertEqual(execute(queries[0]), [(1, "2024-01-30", "OLD", 10.0)])
        self.assertEqual(execute(queries[1]), [(1, 400, 11.0), (2, 200, 11.0)])
        self.assertEqual(execute(queries[2]), [
            ("2024-01-30", "OLD", 10.0, "Tech"),
            ("2024-01-31", "NEW", 11.0, "Tech"),
        ])
        stale = bench.get_queries("OLD", 1, 20240131, (20240130, 20240131), (20240130, 20240131))
        self.assertEqual(execute(stale[0]), [])

    def test_schema_setup_never_drops_or_reuses_existing_schema(self):
        cur = Mock()
        schema = "index_bench_" + "a" * 32
        bench.create_benchmark_schema(cur, schema)
        statements = [call.args[0] for call in cur.execute.call_args_list]
        self.assertEqual(statements[0], f'CREATE SCHEMA "{schema}"')
        self.assertFalse(any("DROP" in statement.upper() for statement in statements))

        cur.reset_mock()
        cur.execute.side_effect = RuntimeError("schema exists")
        with self.assertRaisesRegex(RuntimeError, "schema exists"):
            bench.create_benchmark_schema(cur, schema)
        self.assertEqual(cur.execute.call_count, 1)

        cur.reset_mock(side_effect=True)
        with self.assertRaises(ValueError):
            bench.create_benchmark_schema(cur, 'bench"; DROP SCHEMA public;--')
        cur.execute.assert_not_called()

    def test_empty_query_results_abort_instead_of_reporting_timings(self):
        cur = Mock()
        cur.fetchone.return_value = ([{"Plan": {}}],)
        cur.fetchall.return_value = []
        con = Mock()
        con.cursor.return_value = cur
        queries = bench.get_queries("OLD", 1, 20240130, (20240130, 20240131), (20240130, 20240131))
        with self.assertRaisesRegex(ValueError, "Q1_point returned no rows"):
            bench.run_phase(con, queries, 1)

    def test_artifacts_preserve_plan_and_variant_metadata(self):
        queries = bench.get_queries("OLD", 4, 20240130, (20240130, 20240131), (20240130, 20240131))
        env = {
            "source": "warehouse", "rows": 2, "schema": "fixture",
            "variant_id": "test_variant", "variant_key": 4, "variant_rows": 2,
            "variant_start_date": "2024-01-30", "variant_end_date": "2024-01-31",
            "pg_fact_total_bytes": 100,
        }
        rows = [{"query_id": qid, "query_name": name, "no_index_ms": 4.0,
                 "with_index_ms": 2.0, "speedup": 2.0} for qid, name, _, _ in queries]
        plans = {qid: [{"Plan": {"Node Type": "Fixture"}}] for qid, _, _, _ in queries}
        cur = Mock()
        cur.mogrify.return_value = b"SELECT fixture"
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)
            bench.write_results(out, env, rows, plans, plans, queries, cur)
            self.assertEqual(json.loads((out / "env.json").read_text())["variant_key"], 4)
            self.assertEqual(json.loads((out / "plans_no_index.json").read_text()), plans)
            self.assertEqual(json.loads((out / "plans_with_index.json").read_text()), plans)
            self.assertEqual(len((out / "results.csv").read_text().splitlines()), 4)
            self.assertIn("test_variant", (out / "summary.md").read_text())

    def test_existing_output_directory_is_not_overwritten(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp)
            marker = out / "results.csv"
            marker.write_text("existing", encoding="utf-8")
            with patch.object(bench, "pg_connect") as connect:
                with self.assertRaises(FileExistsError):
                    bench.run_benchmark(SimpleNamespace(output=out), None, None, None)
            connect.assert_not_called()
            self.assertEqual(marker.read_text(encoding="utf-8"), "existing")

    def test_orchestration_writes_artifacts_from_two_controlled_phases(self):
        pg = Mock()
        cur = pg.cursor.return_value
        cur.fetchone.side_effect = [
            (2, 2, 2), (2,), ("OLD", 4, 20240130),
            ("PostgreSQL fixture", "128MB", "4MB", "2"), (101, 55, 156),
        ]
        cur.fetchall.return_value = [
            (20240130, dt.date(2024, 1, 30)), (20240131, dt.date(2024, 1, 31)),
        ]
        cur.mogrify.return_value = b"SELECT fixture"
        duck = Mock()
        before = {"Q1_point": 4.0, "Q2_range": 6.0, "Q3_join": 8.0}
        after = {"Q1_point": 2.0, "Q2_range": 3.0, "Q3_join": 4.0}
        plans = {qid: [{"Plan": {"Node Type": "Fixture"}}] for qid in before}
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "new-results"
            args = SimpleNamespace(output=out, source="warehouse", runs=2)
            with patch.object(bench, "pg_connect", return_value=pg), \
                 patch.object(bench, "build_from_warehouse_pg") as copy, \
                 patch.object(bench, "run_phase", side_effect=[(before, plans), (after, plans)]) as phase, \
                 patch("builtins.print"):
                bench.run_benchmark(args, duck, (4, "available", 2), Path("fixture.duckdb"))
            copy.assert_called_once_with(pg, duck, 4, 2)
            duck.close.assert_called_once()
            pg.close.assert_called_once()
            self.assertEqual(phase.call_args_list[0].args[1], phase.call_args_list[1].args[1])
            statements = [call.args[0] for call in cur.execute.call_args_list]
            self.assertIn("CREATE INDEX idx_fact_security_date ON fact_daily_price (security_key, date_key)",
                          statements)
            self.assertIn("CREATE INDEX idx_fact_date ON fact_daily_price (date_key)", statements)
            env = json.loads((out / "env.json").read_text())
            self.assertEqual((env["variant_key"], env["variant_rows"]), (4, 2))
            self.assertEqual(env["pg_fact_total_bytes"], 156)
            self.assertIn("benchmark client", env["cpu_count_scope"])
            self.assertEqual(json.loads((out / "plans_with_index.json").read_text()), plans)


class WarehouseFixtureTests(unittest.TestCase):
    def setUp(self):
        self.duck = duckdb.connect(":memory:")
        self.addCleanup(self.duck.close)
        ddl = Path(__file__).resolve().parents[2] / "warehouse" / "ddl.sql"
        self.duck.execute(ddl.read_text(encoding="utf-8"))
        self.duck.execute("""
            INSERT INTO dim_variant (variant_key, variant_id, source, cleaning_profile, split_adjust,
                gap_policy, ticker_mapping, dq_exclusions, universe_mode, description)
            VALUES (4, 'available', 'fixture', 'raw', false, 'none', false, false, 'test', 'test'),
                   (7, 'other', 'fixture', 'raw', false, 'none', false, false, 'test', 'test');
            INSERT INTO dim_sector VALUES (10, 'Tech');
            INSERT INTO dim_security (security_key, security_id, ticker, name, sector_key,
                                      valid_from, valid_to, is_current)
            VALUES (3, 'id', 'OLD', 'name', 10, '2020-01-01', '2024-01-30', false),
                   (5, 'id', 'NEW', 'name', 10, '2024-01-31', '9999-12-31', true);
            INSERT INTO dim_date VALUES
                (20240130, '2024-01-30', 2024, 1, 1, 30, 2, true, false),
                (20240131, '2024-01-31', 2024, 1, 1, 31, 3, true, true);
            INSERT INTO fact_daily_price (variant_key, security_key, date_key, source_ticker,
                                          close, volume, is_filled, run_id)
            VALUES (4, 3, 20240130, 'OLD', 10, 100, false, 'fixture'),
                   (4, 5, 20240131, 'NEW', 11, 200, false, 'fixture');
        """)

    def test_variant_selection_handles_available_and_multiple_variants(self):
        self.assertEqual(bench.select_warehouse_variant(self.duck, None), (4, "available", 2))
        with self.assertRaisesRegex(ValueError, "has no fact rows"):
            bench.select_warehouse_variant(self.duck, "other")
        self.duck.execute("""
            INSERT INTO fact_daily_price (variant_key, security_key, date_key, source_ticker,
                                          close, volume, is_filled, run_id)
            VALUES (7, 5, 20240131, 'NEW', 12, 300, false, 'fixture')
        """)
        with self.assertRaisesRegex(ValueError, "Multiple populated variants"):
            bench.select_warehouse_variant(self.duck, None)
        self.assertEqual(bench.select_warehouse_variant(self.duck, "available"), (4, "available", 2))
        self.assertEqual(bench.select_warehouse_variant(self.duck, "other"), (7, "other", 1))

    def test_main_opens_read_only_and_resolves_variant_before_running(self):
        argv = ["bench.py", "--source", "warehouse", "--variant", "available"]
        with patch("sys.argv", argv), \
             patch.dict(bench.os.environ, {"WAREHOUSE_DB": "fixture.duckdb"}), \
             patch("duckdb.connect", return_value=self.duck) as connect, \
             patch.object(bench, "run_benchmark") as run:
            bench.main()
        connect.assert_called_once_with("fixture.duckdb", read_only=True)
        self.assertEqual(run.call_args.args[2], (4, "available", 2))
        self.assertEqual(run.call_args.args[3], Path("fixture.duckdb"))

    def test_copy_uses_warehouse_schema_and_all_selected_rows(self):
        self.duck.execute("""
            INSERT INTO fact_daily_price (variant_key, security_key, date_key, source_ticker,
                                          close, volume, is_filled, run_id)
            VALUES (7, 5, 20240131, 'NEW', 12, 300, false, 'fixture')
        """)
        bench.validate_warehouse_keys(self.duck, 4)
        pg = Mock()
        inserted = {}

        def capture(cur, statement, rows):
            inserted.setdefault(statement.split()[2], []).extend(rows)

        with patch.object(bench, "execute_values", side_effect=capture):
            bench.build_from_warehouse_pg(pg, self.duck, 4, 2)
        self.assertEqual([row[0] for row in inserted["fact_daily_price"]], [4, 4])
        self.assertEqual(inserted["dim_sector"], [(10, "Tech")])
        self.assertEqual(inserted["dim_security"][0][:4], (3, "id", "OLD", 10))
        pg.commit.assert_called_once()

    def test_copy_streams_more_than_one_batch(self):
        self.duck.execute("""
            INSERT INTO dim_security (security_key, security_id, ticker, name, sector_key,
                                      valid_from, valid_to, is_current)
            SELECT 100 + i, 'id' || i, 'T' || i, 'name', 10,
                   DATE '2020-01-01', DATE '9999-12-31', true
            FROM range(10001) t(i);
            INSERT INTO fact_daily_price (variant_key, security_key, date_key, source_ticker,
                                          close, volume, is_filled, run_id)
            SELECT 4, 100 + i, 20240130, 'T' || i, 10, 100, false, 'fixture'
            FROM range(10001) t(i);
        """)
        bench.validate_warehouse_keys(self.duck, 4)
        pg = Mock()
        fact_batches = []

        def capture(cur, statement, rows):
            if "fact_daily_price" in statement:
                fact_batches.append(len(rows))

        with patch.object(bench, "execute_values", side_effect=capture):
            bench.build_from_warehouse_pg(pg, self.duck, 4, 10003)
        self.assertEqual(fact_batches, [10000, 3])
        pg.commit.assert_called_once()

    def test_incomplete_copy_does_not_commit(self):
        pg = Mock()
        with patch.object(bench, "execute_values"):
            with self.assertRaisesRegex(ValueError, "Expected 3 fact rows but copied 2"):
                bench.build_from_warehouse_pg(pg, self.duck, 4, 3)
        pg.commit.assert_not_called()

    @unittest.skipUnless(os.getenv("INDEXES_TEST_POSTGRES") == "1", "opt-in PostgreSQL temporary tables")
    def test_copy_into_postgresql_temporary_tables(self):
        pg = bench.pg_connect()
        self.addCleanup(pg.close)
        cur = pg.cursor()
        cur.execute(bench.TABLES_PG.replace("CREATE TABLE ", "CREATE TEMP TABLE "))
        bench.build_from_warehouse_pg(pg, self.duck, 4, 2)
        cur.execute("""
            SELECT f.variant_key, s.ticker, d.date, f.close, x.sector_name
            FROM fact_daily_price f
            JOIN dim_security s ON s.security_key = f.security_key
            JOIN dim_date d ON d.date_key = f.date_key
            JOIN dim_sector x ON x.sector_key = s.sector_key
            ORDER BY d.date
        """)
        self.assertEqual(cur.fetchall(), [
            (4, "OLD", dt.date(2024, 1, 30), 10.0, "Tech"),
            (4, "NEW", dt.date(2024, 1, 31), 11.0, "Tech"),
        ])

    def test_invalid_as_of_or_missing_dimensions_fail_before_copy(self):
        self.duck.execute("""
            INSERT INTO fact_daily_price (variant_key, security_key, date_key, source_ticker,
                                          close, volume, is_filled, run_id)
            VALUES (4, 3, 20240131, 'OLD', 12, 300, false, 'fixture'),
                   (4, 999, 20240130, 'MISSING', 12, 300, false, 'fixture')
        """)
        with self.assertRaisesRegex(ValueError, "2 fact rows"):
            bench.validate_warehouse_keys(self.duck, 4)

    def test_inconsistent_date_key_is_rejected(self):
        self.duck.execute("UPDATE dim_date SET date = '2024-02-01' WHERE date_key = 20240131")
        with self.assertRaisesRegex(ValueError, "1 fact rows"):
            bench.validate_warehouse_keys(self.duck, 4)


@unittest.skipUnless(os.getenv("INDEXES_TEST_POSTGRES") == "1", "opt-in read-only PostgreSQL fixture")
class PostgreSQLQueryFixtureTests(unittest.TestCase):
    def test_queries_execute_against_read_only_ctes(self):
        fixture = """
            WITH dim_sector(sector_key, sector_name) AS (
                VALUES (1, 'Tech')
            ), dim_security(security_key, ticker, sector_key, valid_from, valid_to) AS (
                VALUES (1, 'OLD', 1, DATE '2020-01-01', DATE '2024-01-30'),
                       (2, 'NEW', 1, DATE '2024-01-31', DATE '9999-12-31')
            ), dim_date(date_key, date) AS (
                VALUES (20240130, DATE '2024-01-30'), (20240131, DATE '2024-01-31')
            ), fact_daily_price(variant_key, security_key, date_key, close, volume) AS (
                VALUES (4, 1, 20240130, 10.0, 100), (4, 2, 20240131, 11.0, 200),
                       (4, 1, 20240131, 12.0, 300), (7, 2, 20240131, 99.0, 900)
            )
        """
        con = bench.pg_connect()
        self.addCleanup(con.close)
        con.set_session(readonly=True, autocommit=True)
        cur = con.cursor()
        queries = bench.get_queries("OLD", 4, 20240130, (20240130, 20240131), (20240130, 20240131))
        outputs = []
        for _, _, sql, params in queries:
            cur.execute(fixture + sql, params)
            outputs.append(cur.fetchall())
        self.assertEqual(outputs[0], [(4, dt.date(2024, 1, 30), "OLD", 10.0)])
        self.assertEqual(outputs[1], [(1, 400, 11.0), (2, 200, 11.0)])
        self.assertEqual(outputs[2], [
            (dt.date(2024, 1, 30), "OLD", 10.0, "Tech"),
            (dt.date(2024, 1, 31), "NEW", 11.0, "Tech"),
        ])


if __name__ == "__main__":
    unittest.main()
