"""#33: drop_fact_price_pk rebuilds an old fact_daily_price (with PRIMARY KEY) all-or-nothing.

Runs on an in-memory DuckDB (no MinIO, no PostgreSQL):
    docker compose -f infra/docker-compose.yml exec -T airflow-scheduler \
        python - -v < tests/test_fact_price_pk_migration.py
"""
import unittest
from unittest import mock

try:
    import duckdb
except ImportError as exc:  # host without the warehouse dependencies
    duckdb = None
    IMPORT_ERROR = exc

PK_COUNT = """SELECT count(*) FROM duckdb_constraints()
              WHERE table_name = 'fact_daily_price' AND constraint_type = 'PRIMARY KEY'"""


@unittest.skipIf(duckdb is None, "requires duckdb (run in the airflow-scheduler container)")
class DropFactPricePkTests(unittest.TestCase):
    def setUp(self):
        from warehouse import common

        self.common = common
        self.ddl = common.DDL.read_text()
        old_ddl = self.ddl.replace("run_id          VARCHAR NOT NULL\n",
                                   "run_id          VARCHAR NOT NULL,\n"
                                   "    PRIMARY KEY (variant_key, security_key, date_key)\n", 1)
        self.assertNotEqual(old_ddl, self.ddl, "could not build the pre-2026-11-29 DDL")
        self.con = duckdb.connect(":memory:")
        self.con.execute(old_ddl)  # a file created before the key was dropped
        cols = [r[0] for r in self.con.execute("DESCRIBE fact_daily_price").fetchall()]
        values = {"variant_key": "v", "security_key": "s", "date_key": "20240100 + d", "source_ticker": "'X'",
                  "is_filled": "false", "run_id": "'r'"}
        select = ", ".join(values.get(c, "NULL") for c in cols)
        self.con.execute(f"""INSERT INTO fact_daily_price SELECT {select}
                             FROM range(1, 4) a(v), range(1, 6) b(s), range(1, 21) c(d)""")
        self.rows = self.state()

    def state(self):
        return (self.con.execute("SELECT count(*) FROM fact_daily_price").fetchone()[0],
                self.con.execute(PK_COUNT).fetchone()[0],
                self.con.execute("SELECT count(*) FROM duckdb_tables() WHERE table_name = 'fact_daily_price__pk'")
                    .fetchone()[0])

    def test_migrates_on_its_own(self):
        self.assertEqual(self.rows, (300, 1, 0))
        self.assertTrue(self.common.drop_fact_price_pk(self.con))
        self.assertEqual(self.state(), (300, 0, 0))
        self.assertFalse(self.common.drop_fact_price_pk(self.con), "second run must be a no-op")

    def test_migrates_inside_the_callers_transaction(self):  # init_db: BEGIN; apply_ddl; ...; COMMIT
        self.con.execute("BEGIN")
        self.common.apply_ddl(self.con)
        self.con.execute("COMMIT")
        self.assertEqual(self.state(), (300, 0, 0))

    def test_failure_mid_way_keeps_the_old_table(self):
        real = self.common.DDL
        fake = mock.Mock(read_text=mock.Mock(side_effect=RuntimeError("killed after the rename")))
        with mock.patch.object(self.common, "DDL", fake):
            with self.assertRaises(RuntimeError):
                self.common.drop_fact_price_pk(self.con)
        self.assertEqual(self.state(), (300, 1, 0), "old table with its key and rows must survive")
        self.assertIs(self.common.DDL, real)
        self.assertTrue(self.common.drop_fact_price_pk(self.con), "a later run migrates normally")
        self.assertEqual(self.state(), (300, 0, 0))


if __name__ == "__main__":
    unittest.main()
