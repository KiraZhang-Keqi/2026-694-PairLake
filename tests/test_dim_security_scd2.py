"""#34: dim_security SCD Type 2 + ticker continuity (FB -> META).

DoD: the as-of query for 2022-01-01 returns FB and for 2023-01-01 META; the stitched FB+META price history has no break
at 2022-06-09. Plus the merge rules of warehouse/init_db.merge_dim_security: a name/sector change opens a new version,
history is kept, keys never change, reruns are no-ops.

Runs on an in-memory DuckDB with the config seeds (no MinIO, no PostgreSQL):
    docker compose -f infra/docker-compose.yml exec -T airflow-scheduler python - -v < tests/test_dim_security_scd2.py
(tests/ is not mounted into the containers, so the file is piped in; warehouse/ and config/ are.)
"""
import datetime as dt
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

try:
    import duckdb  # noqa: F401
    import pandas as pd
except ImportError as exc:  # host without the warehouse dependencies
    duckdb = None
    IMPORT_ERROR = exc

D = dt.date


def as_of_ticker(con, security_id, day):
    rows = con.execute("""SELECT ticker FROM dim_security WHERE security_id = ? AND ? BETWEEN valid_from AND valid_to""",
                       [security_id, day]).fetchall()
    return [r[0] for r in rows]


@unittest.skipIf(duckdb is None, "requires duckdb + pandas (run in the airflow-scheduler container)")
class DimSecurityScd2Tests(unittest.TestCase):
    def setUp(self):
        from warehouse import init_db
        from warehouse.common import apply_ddl, connect

        self.m = init_db
        self.con = connect(":memory:", s3=False)
        apply_ddl(self.con)
        self.ranges = init_db.sector_ranges()
        init_db.load_dim_sector(self.con, self.ranges)
        self.universe = pd.read_csv(init_db.DEV_UNIVERSE, dtype={"cik": "Int64", "sic": "Int32"})
        sec = pd.read_csv(init_db.MANUAL_CSV, dtype={"cik": "Int64", "sic": "Int32"})
        sec["delist_date"] = pd.to_datetime(sec["delist_date"]).dt.date
        sec["source"] = "manual"
        self.securities = sec
        ch = pd.read_csv(init_db.CHANGES_CSV, dtype={"cik": "Int64"})
        ch["change_date"] = pd.to_datetime(ch["change_date"]).dt.date
        self.changes = ch

    def merge(self, as_of, universe=None, changes=None):
        df = self.m.build_securities(self.universe if universe is None else universe, self.securities,
                                     self.changes if changes is None else changes, self.ranges)
        return self.m.merge_dim_security(self.con, self.m.with_sector_keys(self.con, df), as_of)

    def meta_id(self):
        return self.con.execute("SELECT DISTINCT security_id FROM dim_security WHERE ticker = 'META'").fetchone()[0]

    def snapshot(self):
        return self.con.execute("SELECT * FROM dim_security ORDER BY security_key").fetchall()

    # ---------------------------------------------------------------- DoD
    def test_as_of_query_returns_fb_then_meta(self):
        self.merge(D(2026, 11, 1))
        sid = self.meta_id()
        self.assertEqual(sid, "CIK1326801")
        self.assertEqual(as_of_ticker(self.con, sid, D(2022, 1, 1)), ["FB"])
        self.assertEqual(as_of_ticker(self.con, sid, D(2022, 6, 8)), ["FB"])
        self.assertEqual(as_of_ticker(self.con, sid, D(2022, 6, 9)), ["META"])
        self.assertEqual(as_of_ticker(self.con, sid, D(2023, 1, 1)), ["META"])
        current = self.con.execute("SELECT ticker FROM dim_security WHERE security_id = ? AND is_current", [sid]).fetchall()
        self.assertEqual(current, [("META",)])

    def test_stitched_fb_meta_history_has_no_break(self):
        from warehouse.load_prices import resolve_keys

        self.merge(D(2026, 11, 1))
        days = [d.date() for d in pd.bdate_range("2022-06-01", "2022-06-17")]
        self.con.register("days", pd.DataFrame({"d": days}))
        self.con.execute("""INSERT INTO dim_date SELECT CAST(strftime(d, '%Y%m%d') AS INTEGER), d, year(d), quarter(d),
                            month(d), day(d), isodow(d), true, false FROM days""")
        for mapped in (True, False):  # with ticker mapping staging says META throughout; without it, FB until 06-08
            with self.subTest(ticker_mapping=mapped):
                rows = [{"ticker": "META" if mapped or d >= D(2022, 6, 9) else "FB",
                         "source_ticker": "FB" if d < D(2022, 6, 9) else "META", "trade_date": d} for d in days]
                self.con.register("raw_df", pd.DataFrame(rows))
                self.con.execute("CREATE OR REPLACE TEMP TABLE raw_src AS SELECT * FROM raw_df")
                resolve_keys(self.con, 1)
                got = self.con.execute("""
                    SELECT s.trade_date, d.security_id, d.ticker FROM src s
                    LEFT JOIN dim_security d ON d.security_key = s.security_key ORDER BY s.trade_date""").fetchall()
                self.assertEqual([r[0] for r in got], days, "a trading day is missing from the stitched history")
                self.assertEqual({r[1] for r in got}, {"CIK1326801"}, "history split across securities")
                self.assertEqual([r[2] for r in got], ["FB" if d < D(2022, 6, 9) else "META" for d in days])

    # ---------------------------------------------------------------- merge rules
    def test_rerun_with_same_input_changes_nothing(self):
        self.merge(D(2026, 11, 1))
        before = self.snapshot()
        self.assertEqual(self.merge(D(2026, 11, 1)), (0, 0))
        self.assertEqual(self.merge(D(2026, 11, 2)), (0, 0))
        self.assertEqual(self.snapshot(), before)

    def test_name_and_sector_change_opens_a_new_version(self):
        self.merge(D(2026, 1, 1))
        old = self.con.execute("SELECT security_key, security_id, name, sector_key FROM dim_security "
                               "WHERE ticker = 'AAPL'").fetchall()
        self.assertEqual(len(old), 1)
        key, sid, old_name, old_sector = old[0]

        changed = self.universe.copy()
        i = changed.index[changed.ticker == "AAPL"][0]
        changed.loc[i, "name"] = "Apple Holdings Inc."
        changed.loc[i, "sic"] = 4911  # electric services -> Utilities
        changed.loc[i, "sector"] = "Utilities"
        self.assertEqual(self.merge(D(2026, 6, 1), universe=changed), (1, 1))

        v = self.con.execute("""SELECT security_key, name, sector_key, valid_from, valid_to, is_current FROM dim_security
                                WHERE security_id = ? ORDER BY valid_from""", [sid]).fetchall()
        self.assertEqual(len(v), 2)
        self.assertEqual(v[0][0], key, "the old version keeps its key")
        self.assertEqual(v[0][1:3], (old_name, old_sector))
        self.assertEqual(v[0][4:], (D(2026, 5, 31), False))
        self.assertEqual(v[1][1], "Apple Holdings Inc.")
        self.assertNotEqual(v[1][2], old_sector)
        self.assertEqual(v[1][3:], (D(2026, 6, 1), D(9999, 12, 31), True))
        # as-of reads see the attributes valid then
        name_on = lambda d: self.con.execute("SELECT name FROM dim_security WHERE security_id = ? "
                                             "AND ? BETWEEN valid_from AND valid_to", [sid, d]).fetchone()[0]
        self.assertEqual(name_on(D(2026, 3, 1)), old_name)
        self.assertEqual(name_on(D(2026, 7, 1)), "Apple Holdings Inc.")
        # rerunning the changed snapshot (same or later day) adds nothing
        self.assertEqual(self.merge(D(2026, 6, 1), universe=changed), (0, 0))
        self.assertEqual(self.merge(D(2026, 6, 2), universe=changed), (0, 0))

    def test_closed_ticker_segment_keeps_its_history(self):
        self.merge(D(2026, 1, 1))
        changed = self.universe.copy()
        changed.loc[changed.ticker == "META", "name"] = "Meta Renamed Inc."
        opened, closed = self.merge(D(2026, 6, 1), universe=changed)
        self.assertEqual((opened, closed), (1, 1), "only the open META segment gets a new version")
        fb = self.con.execute("SELECT name, valid_to FROM dim_security WHERE ticker = 'FB'").fetchall()
        self.assertEqual(fb, [("Meta Platforms, Inc.", D(2022, 6, 8))])

    def test_out_of_order_change_preserves_later_version_and_rerun(self):
        self.merge(D(2024, 1, 1))
        future = self.universe.copy()
        future.loc[future.ticker == "AAPL", "name"] = "Future Apple"
        self.merge(D(2026, 6, 1), universe=future)
        future_before = self.con.execute(
            "SELECT security_key, name, valid_from, valid_to, is_current "
            "FROM dim_security WHERE ticker = 'AAPL' AND valid_from = ?",
            [D(2026, 6, 1)],
        ).fetchone()

        historical = self.universe.copy()
        historical.loc[historical.ticker == "AAPL", "name"] = "Historical Apple"
        self.assertEqual(self.merge(D(2025, 6, 1), universe=historical), (1, 1))
        versions = self.con.execute(
            "SELECT name, valid_from, valid_to, is_current FROM dim_security "
            "WHERE ticker = 'AAPL' ORDER BY valid_from"
        ).fetchall()
        self.assertEqual(versions[1], ("Historical Apple", D(2025, 6, 1), D(2026, 5, 31), False))
        self.assertEqual(self.con.execute(
            "SELECT security_key, name, valid_from, valid_to, is_current "
            "FROM dim_security WHERE ticker = 'AAPL' AND valid_from = ?",
            [D(2026, 6, 1)],
        ).fetchone(), future_before)
        before = self.snapshot()
        self.assertEqual(self.merge(D(2025, 6, 1), universe=historical), (0, 0))
        self.assertEqual(self.snapshot(), before)

    def test_snapshot_selection_uses_latest_available_per_source(self):
        from warehouse import common

        with tempfile.TemporaryDirectory() as tmp:
            for source, day, value in [
                ("manual", "2024-01-01", "manual-old"),
                ("manual", "2024-03-01", "manual-new"),
                ("sec", "2024-02-01", "sec-old"),
                ("sec", "2024-04-01", "sec-new"),
            ]:
                folder = Path(tmp) / "raw" / "securities" / f"source={source}" / f"dt={day}"
                folder.mkdir(parents=True)
                # Path inline, not as a parameter: DuckDB 1.5 and 2.0 bind COPY's
                # "TO ?" in a different order relative to the SELECT parameters.
                target = str(folder / "part.parquet").replace("'", "''")
                self.con.execute(f"COPY (SELECT ?::VARCHAR AS name) TO '{target}' (FORMAT PARQUET)", [value])
            with patch.object(common, "LAKE", tmp):
                selected = common.latest_snapshot(self.con, "securities", D(2024, 3, 15))
                self.assertEqual(set(selected["name"]), {"manual-new", "sec-old"})
                with self.assertRaisesRegex(ValueError, "no securities snapshot available"):
                    common.latest_snapshot(self.con, "securities", D(2023, 12, 31))
                folder = Path(tmp) / "raw" / "securities" / "source=other" / "dt=2024-04-01"
                folder.mkdir(parents=True)
                self.con.execute("COPY (SELECT 'other-new' AS name) TO ? (FORMAT PARQUET)",
                                 [str(folder / "part.parquet")])
                with self.assertRaisesRegex(ValueError, "other"):
                    common.latest_snapshot(self.con, "securities", D(2024, 3, 15))

    def test_pre_rename_snapshot_does_not_extend_old_ticker_over_newer_ticker(self):
        segments = self.m.with_sector_keys(
            self.con, self.m.build_securities(self.universe, self.securities, self.changes, self.ranges))
        self.m.merge_dim_security(self.con, segments, D(2026, 1, 1))
        fb = segments[segments.ticker == "FB"].copy()
        fb.loc[:, "valid_to"] = self.m.MAX_DATE
        fb.loc[:, "is_current"] = True
        before = self.snapshot()
        self.m.merge_dim_security(self.con, fb, D(2021, 1, 1))
        self.assertEqual(self.snapshot(), before)

    def test_historical_snapshot_must_supply_security_attributes(self):
        universe = self.universe[self.universe.ticker == "AAPL"]
        missing = self.securities[self.securities.ticker == "AAPL"]
        with self.assertRaisesRegex(ValueError, "historical security snapshot lacks.*AAPL"):
            self.m.build_securities(universe, missing, self.changes, self.ranges,
                                   require_snapshot_attributes=True)
        snapshot = self.securities.iloc[:1].copy()
        snapshot.loc[:, "ticker"] = "AAPL"
        snapshot.loc[:, "cik"] = 320193
        snapshot.loc[:, "sic"] = 3571
        snapshot.loc[:, "name"] = "Apple historical snapshot"
        snapshot.loc[:, "successor_ticker"] = None
        snapshot.loc[:, "is_delisted"] = False
        result = self.m.build_securities(universe, snapshot, self.changes, self.ranges,
                                         require_snapshot_attributes=True)
        self.assertEqual(result.iloc[0]["name"], "Apple historical snapshot")

    def test_historical_snapshot_without_cik_loads(self):
        # FDIC filers (FRCB/SRC FRC, SBNY) have no SEC CIK: a historical (daily DAG) load must not fail on them
        banks = self.universe[self.universe.ticker.isin(["FRCB", "SBNY"])]
        self.assertEqual(len(banks), 2)
        result = self.m.build_securities(banks, self.securities, self.changes, self.ranges,
                                         require_snapshot_attributes=True)
        self.assertEqual(set(result.universe_ticker), {"FRCB", "SBNY"})
        self.assertTrue(result.cik.isna().all())
        self.assertTrue(all(sid.startswith("T") for sid in result.security_id))

    def test_historical_load_does_not_fall_back_to_current_seeds(self):
        with patch.object(self.m, "latest_snapshot", return_value=None):
            with self.assertRaisesRegex(ValueError, "historical securities snapshot unavailable"):
                self.m._manual_securities(self.con, D(2020, 1, 1))
            with self.assertRaisesRegex(ValueError, "historical ticker_changes snapshot unavailable"):
                self.m._ticker_changes(self.con, D(2020, 1, 1))

    def test_historical_merge_does_not_reverse_later_scd1_corrections(self):
        segments = self.m.with_sector_keys(
            self.con, self.m.build_securities(self.universe, self.securities, self.changes, self.ranges))
        self.m.merge_dim_security(self.con, segments, D(2024, 1, 1))
        later = segments.copy()
        later.loc[later.ticker == "AAPL", "name"] = "Future Apple"
        later.loc[later.ticker == "AAPL", "delisted_on"] = D(2026, 3, 1)
        self.m.merge_dim_security(self.con, later, D(2026, 6, 1))
        historical = segments.copy()
        historical.loc[historical.ticker == "AAPL", "name"] = "Historical Apple"
        self.m.merge_dim_security(self.con, historical, D(2025, 6, 1))
        dates = self.con.execute(
            "SELECT DISTINCT delisted_on FROM dim_security WHERE ticker = 'AAPL'"
        ).fetchall()
        self.assertEqual(dates, [(D(2026, 3, 1),)])

    def test_historical_split_rekeys_existing_facts_by_their_dates(self):
        self.merge(D(2024, 1, 1))
        future = self.universe.copy()
        future.loc[future.ticker == "AAPL", "name"] = "Future Apple"
        self.merge(D(2026, 6, 1), universe=future)
        old_key = self.con.execute(
            "SELECT security_key FROM dim_security WHERE ticker = 'AAPL' AND valid_from < ?",
            [D(2026, 6, 1)],
        ).fetchone()[0]
        for day in (20250101, 20250701):
            self.con.execute(
                """INSERT INTO fact_daily_price
                   (variant_key, security_key, date_key, source_ticker, is_filled, run_id)
                   VALUES (1, ?, ?, 'AAPL', false, 'run')""", [old_key, day])
        self.con.execute(
            """INSERT INTO fact_pair_funnel
               (variant_key, pair_id, security_key_a, security_key_b, sector_key,
                formation_start, formation_end_key, n_obs, stage_reached,
                corr_threshold, coint_threshold, run_id)
               VALUES (1, 'AAPL:X', ?, ?, 1, DATE '2025-01-01', 20250701,
                       1, 'same_sector', 0.8, 0.05, 'run')""", [old_key, old_key])
        self.con.execute(
            """INSERT INTO fact_pair_stats
               (variant_key, pair_id, security_key_a, security_key_b, formation_start,
                formation_end_key, n_obs, corr, hedge_ratio, intercept, coint_pvalue,
                spread_mean, spread_std, run_id)
               VALUES (1, 'AAPL:X', ?, ?, DATE '2025-01-01', 20250701,
                       1, 0.9, 1, 0, 0.01, 0, 1, 'run')""", [old_key, old_key])
        historical = self.universe.copy()
        historical.loc[historical.ticker == "AAPL", "name"] = "Historical Apple"
        self.merge(D(2025, 6, 1), universe=historical)
        new_key = self.con.execute(
            "SELECT security_key FROM dim_security WHERE ticker = 'AAPL' AND valid_from = ?",
            [D(2025, 6, 1)],
        ).fetchone()[0]
        self.assertEqual(self.con.execute(
            "SELECT date_key, security_key FROM fact_daily_price ORDER BY date_key"
        ).fetchall(), [(20250101, old_key), (20250701, new_key)])
        for table in ("fact_pair_funnel", "fact_pair_stats"):
            self.assertEqual(self.con.execute(
                f"SELECT security_key_a, security_key_b FROM {table}"
            ).fetchone(), (new_key, new_key))

    def test_ticker_change_arriving_later_splits_the_segment(self):
        no_changes = self.changes.iloc[0:0]
        self.merge(D(2026, 1, 1), changes=no_changes)
        sid = self.meta_id()
        self.assertEqual(as_of_ticker(self.con, sid, D(2022, 1, 1)), ["META"])
        meta_key = self.con.execute("SELECT security_key FROM dim_security WHERE ticker = 'META'").fetchone()[0]
        self.con.execute(
            """INSERT INTO fact_daily_price
               (variant_key, security_key, date_key, source_ticker, is_filled, run_id)
               VALUES (1, ?, 20220103, 'FB', false, 'run')""", [meta_key])

        self.merge(D(2026, 6, 1))
        self.assertEqual(as_of_ticker(self.con, sid, D(2022, 1, 1)), ["FB"])
        self.assertEqual(as_of_ticker(self.con, sid, D(2023, 1, 1)), ["META"])
        self.assertEqual(self.con.execute("SELECT security_key FROM dim_security WHERE ticker = 'META'").fetchone()[0],
                         meta_key, "the existing META version keeps its key")
        self.assertEqual(self.con.execute(
            """SELECT d.ticker FROM fact_daily_price f JOIN dim_security d USING (security_key)
               WHERE f.date_key = 20220103"""
        ).fetchone(), ("FB",))

    def test_one_current_version_and_no_overlaps(self):
        self.merge(D(2026, 1, 1))
        changed = self.universe.copy()
        changed.loc[changed.ticker == "META", "sic"] = 4911
        changed.loc[changed.ticker == "META", "sector"] = "Utilities"
        self.merge(D(2026, 6, 1), universe=changed)
        bad_current = self.con.execute("""SELECT security_id FROM dim_security GROUP BY security_id
                                          HAVING count(*) FILTER (WHERE is_current) <> 1""").fetchall()
        self.assertEqual(bad_current, [])
        overlaps = self.con.execute("""
            SELECT a.security_id FROM dim_security a JOIN dim_security b
              ON a.security_id = b.security_id AND a.security_key < b.security_key
             AND a.valid_from <= b.valid_to AND b.valid_from <= a.valid_to""").fetchall()
        self.assertEqual(overlaps, [])


if __name__ == "__main__":
    unittest.main()
