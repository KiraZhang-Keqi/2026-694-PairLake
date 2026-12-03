"""Focused tests for window-scoped curated output and warehouse replacement."""
from datetime import date, timedelta
from pathlib import Path
from unittest.mock import Mock

import duckdb
import pandas as pd
import pytest

from dq.impact import compute
from spark_jobs.common.curated import window_path
from warehouse import load_curated
from warehouse.quality_curated import run_checks


SIGNAL_SCHEMA = """
    pair_id VARCHAR, param_set_id VARCHAR, trade_date DATE,
    price_a DOUBLE, price_b DOUBLE, spread DOUBLE, spread_mean DOUBLE,
    spread_std DOUBLE, zscore DOUBLE, signal VARCHAR, position TINYINT
"""


def _write_signals(con, root, variant, start, end, suffix, rows):
    output = (window_path(str(root), "signals", variant, start, end, suffix)
              + "/part-000.parquet")
    output = Path(output)
    output.parent.mkdir(parents=True, exist_ok=True)
    con.execute(f"CREATE OR REPLACE TEMP TABLE signal_output ({SIGNAL_SCHEMA})")
    if rows:
        con.executemany(
            "INSERT INTO signal_output VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            rows,
        )
    con.execute(f"COPY signal_output TO '{output.as_posix()}' (FORMAT PARQUET)")


def _signal(day, param_set_id, pair_id="A:B"):
    return (pair_id, param_set_id, date.fromisoformat(day),
            100.0, 110.0, 0.1, 0.0, 0.2, 0.5, "HOLD", 0)


def test_window_paths_separate_variants_windows_and_output_sets(tmp_path):
    root = str(tmp_path)
    base = window_path(root, "signals", "v1", "2023-01-03", "2023-01-04")
    params = window_path(
        root, "signals", "v1", "2023-01-03", "2023-01-04",
        suffix="params-lb60_in2.0_out0.5",
    )
    grid = window_path(
        root, "signals", "v1", "2023-01-03", "2023-01-04", suffix="grid")

    assert len({base, params, grid}) == 3
    assert params != window_path(
        root, "signals", "v2", "2023-01-03", "2023-01-04",
        suffix="params-lb60_in2.0_out0.5",
    )
    assert params.endswith(
        "/signals/variant_id=v1/window=2023-01-03_2023-01-04"
        "__params-lb60_in2.0_out0.5")


def test_loader_replaces_empty_parameter_window_without_touching_others(tmp_path):
    source = tmp_path / "curated"
    con = duckdb.connect(":memory:")
    load_curated.apply_ddl(con)
    days = [date(2023, 1, 3) + timedelta(days=i) for i in range(4)]
    con.executemany(
        "INSERT INTO dim_date VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
        [(int(day.strftime("%Y%m%d")), day, day.year, (day.month - 1) // 3 + 1,
          day.month, day.day, day.isoweekday(), True, False) for day in days],
    )
    con.executemany(
        """INSERT INTO dim_variant
           (variant_key, variant_id, source, cleaning_profile, split_adjust, gap_policy,
            ticker_mapping, dq_exclusions, universe_mode)
           VALUES (?, ?, 'test', 'raw', false, 'none', false, false, 'survivors')""",
        [(1, "v1"), (2, "v2")],
    )
    try:
        first_window = ("2023-01-03", "2023-01-04")
        second_window = ("2023-01-05", "2023-01-06")
        _write_signals(
            con, source, "v1", *first_window, "params-lb60_in2.0_out0.5",
            [_signal("2023-01-03", "lb60_in2.0_out0.5"),
             _signal("2023-01-04", "lb60_in2.0_out0.5")],
        )
        _write_signals(
            con, source, "v1", *first_window, "params-lb30_in1.5_out0.5",
            [_signal("2023-01-03", "lb30_in1.5_out0.5"),
             _signal("2023-01-04", "lb30_in1.5_out0.5")],
        )
        _write_signals(
            con, source, "v1", *second_window, "grid",
            [_signal("2023-01-05", "lb90_in2.5_out0.5"),
             _signal("2023-01-06", "lb90_in2.5_out0.5")],
        )
        _write_signals(
            con, source, "v2", *first_window, "grid",
            [_signal("2023-01-03", "lb60_in2.0_out0.5"),
             _signal("2023-01-04", "lb60_in2.0_out0.5")],
        )

        for variant in ("v1", "v2"):
            load_curated.run(
                con, load_curated._NoMeta(), f"run-{variant}", variant,
                ["signals"], str(source),
            )

        _write_signals(
            con, source, "v1", *first_window, "params-lb60_in2.0_out0.5", [])
        result = load_curated.run(
            con, load_curated._NoMeta(), "run-v1-empty", "v1",
            ["signals"], str(source),
        )

        assert result["signals"] == (4, 6, 4)
        actual = con.execute(
            """SELECT v.variant_id, d.date, f.param_set_id
               FROM fact_signal f
               JOIN dim_variant v USING (variant_key)
               JOIN dim_date d USING (date_key)
               ORDER BY v.variant_id, d.date, f.param_set_id"""
        ).fetchall()
        assert actual == [
            ("v1", date(2023, 1, 3), "lb30_in1.5_out0.5"),
            ("v1", date(2023, 1, 4), "lb30_in1.5_out0.5"),
            ("v1", date(2023, 1, 5), "lb90_in2.5_out0.5"),
            ("v1", date(2023, 1, 6), "lb90_in2.5_out0.5"),
            ("v2", date(2023, 1, 3), "lb60_in2.0_out0.5"),
            ("v2", date(2023, 1, 4), "lb60_in2.0_out0.5"),
        ]

        rerun = load_curated.run(
            con, load_curated._NoMeta(), "run-v1-repeat", "v1",
            ["signals"], str(source),
        )
        assert rerun["signals"] == (4, 4, 4)
        assert con.execute("SELECT count(*) FROM fact_signal").fetchone()[0] == 6

        _write_signals(con, source, "v1", *second_window, "grid", [])
        empty_window = load_curated.run(
            con, load_curated._NoMeta(), "run-v1-empty-window", "v1",
            ["signals"], str(source),
        )
        assert empty_window["signals"] == (2, 4, 2)
        remaining = con.execute(
            """SELECT v.variant_id, d.date
               FROM fact_signal f
               JOIN dim_variant v USING (variant_key)
               JOIN dim_date d USING (date_key)
               ORDER BY v.variant_id, d.date"""
        ).fetchall()
        assert remaining == [
            ("v1", date(2023, 1, 3)),
            ("v1", date(2023, 1, 4)),
            ("v2", date(2023, 1, 3)),
            ("v2", date(2023, 1, 4)),
        ]
    finally:
        con.close()


def test_scoped_loader_requires_current_output_and_preserves_other_windows(tmp_path):
    source = tmp_path / "curated"
    con = duckdb.connect(":memory:")
    load_curated.apply_ddl(con)
    con.executemany(
        "INSERT INTO dim_date VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
        [(20230103, date(2023, 1, 3), 2023, 1, 1, 3, 2, True, False),
         (20230104, date(2023, 1, 4), 2023, 1, 1, 4, 3, True, False)],
    )
    con.execute(
        """INSERT INTO dim_variant
           (variant_key, variant_id, source, cleaning_profile, split_adjust, gap_policy,
            ticker_mapping, dq_exclusions, universe_mode)
           VALUES (1, 'v1', 'test', 'raw', false, 'none', false, false, 'survivors')"""
    )
    try:
        _write_signals(con, source, "v1", "2023-01-03", "2023-01-03", "grid",
                       [_signal("2023-01-03", "p")])
        _write_signals(con, source, "v1", "2023-01-04", "2023-01-04", "grid",
                       [_signal("2023-01-04", "p")])
        scope = {"signals": ("2023-01-03", "2023-01-03", "grid")}
        result = load_curated.run(
            con, load_curated._NoMeta(), "first", "v1", ["signals"], str(source),
            window_scope=scope,
        )
        assert result["signals"] == (1, 0, 1)
        assert con.execute("SELECT date_key FROM fact_signal").fetchall() == [(20230103,)]
        missing = {"signals": ("2023-01-05", "2023-01-05", "grid")}
        with pytest.raises(load_curated.Blocked, match="signals"):
            load_curated.run(
                con, load_curated._NoMeta(), "missing", "v1", ["signals"], str(source),
                window_scope=missing,
            )
        assert con.execute("SELECT date_key FROM fact_signal").fetchall() == [(20230103,)]
        _write_signals(con, source, "v1", "2023-01-03", "2023-01-03", "grid",
                       [_signal("2023-01-04", "p")])
        with pytest.raises(load_curated.Blocked, match="requested test window"):
            load_curated.run(
                con, load_curated._NoMeta(), "outside", "v1", ["signals"], str(source),
                window_scope=scope,
            )
        assert con.execute("SELECT date_key FROM fact_signal").fetchall() == [(20230103,)]
        _write_signals(con, source, "v1", "2023-01-03", "2023-01-03", "grid", [])
        empty = load_curated.run(
            con, load_curated._NoMeta(), "empty", "v1", ["signals"], str(source),
            window_scope=scope,
        )
        assert empty["signals"] == (0, 1, 0)
        assert con.execute("SELECT count(*) FROM fact_signal").fetchall()[0][0] == 0
    finally:
        con.close()


def test_scoped_cli_rejects_partial_and_invalid_windows():
    with pytest.raises(SystemExit) as partial:
        load_curated.main(["--variant", "v1", "--formation-start", "2024-06-03"])
    assert partial.value.code == 2
    with pytest.raises(SystemExit) as invalid:
        load_curated.main([
            "--variant", "v1", "--formation-start", "2024-06-03",
            "--formation-end", "2024-06-10", "--test-start", "2024-06-10",
            "--test-end", "2024-06-11",
        ])
    assert invalid.value.code == 2


@pytest.mark.parametrize(
    ("table", "start", "end"),
    [
        ("signals", "2023-01-02", "2023-01-02"),
        ("signals", "2023-01-04", "2023-01-04"),
        ("backtest", "2023-01-02", "2023-01-03"),
        ("backtest", "2023-01-03", "2023-01-04"),
    ],
)
def test_scoped_loader_rejects_rows_outside_requested_window(tmp_path, table, start, end):
    source = tmp_path / "curated"
    con = duckdb.connect(":memory:")
    load_curated.apply_ddl(con)
    con.executemany(
        "INSERT INTO dim_date VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
        [(int(day.strftime("%Y%m%d")), day, 2023, 1, 1, day.day, day.isoweekday(), True, False)
         for day in (date(2023, 1, 2), date(2023, 1, 3), date(2023, 1, 4))],
    )
    con.execute(
        """INSERT INTO dim_variant
           (variant_key, variant_id, source, cleaning_profile, split_adjust, gap_policy,
            ticker_mapping, dq_exclusions, universe_mode)
           VALUES (1, 'v1', 'test', 'raw', false, 'none', false, false, 'survivors')"""
    )
    scope = {table: ("2023-01-03", "2023-01-03", "grid")}
    try:
        if table == "signals":
            _write_signals(con, source, "v1", "2023-01-03", "2023-01-03", "grid",
                           [_signal(start, "p")])
        else:
            directory = Path(window_path(
                str(source), table, "v1", "2023-01-03", "2023-01-03", "grid"
            ))
            directory.mkdir(parents=True, exist_ok=True)
            path = (directory / "part-000.parquet").as_posix()
            con.execute(f"""COPY (SELECT 'A:B' AS pair_id, 'p' AS param_set_id,
                30 AS lookback, 2.0 AS entry_z, 0.5 AS exit_z,
                DATE '{start}' AS test_start, DATE '{end}' AS test_end,
                1 AS n_days, 0 AS n_trades, 0 AS days_in_market, 0.0 AS total_return,
                0.0 AS sharpe, 0.0 AS max_drawdown, 0.0 AS worst_day)
                TO '{path}' (FORMAT PARQUET)""")
        with pytest.raises(load_curated.Blocked, match="requested test window"):
            load_curated.run(
                con, load_curated._NoMeta(), "bad-window", "v1", [table],
                str(source), window_scope=scope,
            )
        fact_table = load_curated.TABLES[table][0]
        assert con.execute(f"SELECT count(*) FROM {fact_table}").fetchone()[0] == 0
    finally:
        con.close()


def test_daily_position_state_is_atomic_idempotent_and_preserves_later_runs(tmp_path, monkeypatch):
    from warehouse.common import daily_position_state

    source = tmp_path / "curated"
    database = tmp_path / "warehouse.duckdb"
    con = duckdb.connect(str(database))
    load_curated.apply_ddl(con)
    con.execute("""INSERT INTO dim_variant
        (variant_key, variant_id, source, cleaning_profile, split_adjust, gap_policy,
         ticker_mapping, dq_exclusions, universe_mode)
        VALUES (1, 'v1', 'test', 'raw', false, 'none', false, false, 'survivors')""")
    con.execute("""INSERT INTO dim_date VALUES
        (20240105, '2024-01-05', 2024, 1, 1, 5, 5, true, false),
        (20240108, '2024-01-08', 2024, 1, 1, 8, 1, true, false),
        (20240109, '2024-01-09', 2024, 1, 1, 9, 2, true, false)""")

    def write(day, position, beta, zscore=0.5):
        output = Path(window_path(str(source), "signals", "v1", day, day, "grid"))
        output.mkdir(parents=True, exist_ok=True)
        path = (output / "part-000.parquet").as_posix()
        con.execute(f"""COPY (SELECT 'A:B' AS pair_id, 'p' AS param_set_id,
            DATE '{day}' AS trade_date, 100.0 AS price_a, 110.0 AS price_b,
            0.1 AS spread, 0.0 AS spread_mean, 0.2 AS spread_std, {zscore} AS zscore,
            'HOLD' AS signal, {position}::TINYINT AS position,
            DATE '2023-01-02' AS model_formation_start,
            DATE '2023-12-29' AS model_formation_end,
            {beta}::DOUBLE AS model_hedge_ratio)
            TO '{path}' (FORMAT PARQUET)""")

    def load(day, run_id):
        return load_curated.run(
            con, load_curated._NoMeta(), run_id, "v1", ["signals"], str(source),
            window_scope={"signals": (day, day, "grid")}, persist_daily_state=True)

    try:
        write("2024-01-05", 1, 1.25)
        load("2024-01-05", "first")
        load("2024-01-05", "repeat")
        con.close()
        con = duckdb.connect(str(database))
        snapshot_run, state = daily_position_state(con, "v1", date(2024, 1, 5))
        assert snapshot_run == "repeat"
        assert state == [("A:B", "p", 1, date(2023, 1, 2), date(2023, 12, 29),
                          1.25, 100.0, 110.0)]
        with pytest.raises(ValueError, match="snapshot missing"):
            daily_position_state(con, "v1", date(2024, 1, 8))
        assert con.execute("""SELECT position, model_formation_end, model_hedge_ratio,
                                     price_a, price_b FROM daily_position_state""").fetchall() == [
            (1, date(2023, 12, 29), 1.25, 100.0, 110.0)]
        assert con.execute("SELECT state_date, open_count FROM daily_position_snapshots").fetchall() == [
            (date(2024, 1, 5), 1)]
        write("2024-01-08", 0, 1.25)
        load("2024-01-08", "next")
        assert con.execute("""SELECT state_date, open_count FROM daily_position_snapshots
                              ORDER BY state_date""").fetchall() == [
            (date(2024, 1, 5), 1), (date(2024, 1, 8), 0)]
        assert daily_position_state(con, "v1", date(2024, 1, 8)) == ("next", [])
        load("2024-01-05", "identical-history")
        assert daily_position_state(con, "v1", date(2024, 1, 8)) == ("next", [])
        write("2024-01-05", 1, 1.25, zscore=0.4)
        with pytest.raises(load_curated.Blocked, match="later daily"):
            load("2024-01-05", "changed-signal")
        write("2024-01-05", -1, 1.25)
        with pytest.raises(load_curated.Blocked, match="later daily"):
            load("2024-01-05", "stale")
        assert con.execute("SELECT position FROM daily_position_state").fetchall() == [(1,)]
        assert con.execute("""SELECT position FROM fact_signal WHERE date_key = 20240105""").fetchone() == (1,)
        write("2024-01-09", 1, 1.25)
        persist = load_curated.load_daily_state

        def fail_after_state(*args):
            persist(*args)
            raise RuntimeError("interrupted state load")

        with monkeypatch.context() as patch:
            patch.setattr(load_curated, "load_daily_state", fail_after_state)
            with pytest.raises(RuntimeError, match="interrupted state load"):
                load("2024-01-09", "interrupted")
        assert con.execute("SELECT count(*) FROM fact_signal WHERE date_key = 20240109").fetchone() == (0,)
        assert con.execute("SELECT count(*) FROM daily_position_snapshots WHERE state_date = '2024-01-09'").fetchone() == (0,)
        con.execute("UPDATE fact_signal SET run_id = 'other' WHERE date_key = 20240105")
        with pytest.raises(ValueError, match="inconsistent"):
            daily_position_state(con, "v1", date(2024, 1, 5))
    finally:
        con.close()


def test_daily_position_state_rejects_missing_model_without_changing_signals(tmp_path):
    source = tmp_path / "curated"
    con = duckdb.connect(":memory:")
    load_curated.apply_ddl(con)
    con.execute("""INSERT INTO dim_variant
        (variant_key, variant_id, source, cleaning_profile, split_adjust, gap_policy,
         ticker_mapping, dq_exclusions, universe_mode)
        VALUES (1, 'v1', 'test', 'raw', false, 'none', false, false, 'survivors')""")
    con.execute("INSERT INTO dim_date VALUES (20240105, '2024-01-05', 2024, 1, 1, 5, 5, true, false)")
    try:
        _write_signals(con, source, "v1", "2024-01-05", "2024-01-05", "grid",
                       [_signal("2024-01-05", "p")])
        with pytest.raises(load_curated.Blocked, match="formation"):
            load_curated.run(
                con, load_curated._NoMeta(), "bad", "v1", ["signals"], str(source),
                window_scope={"signals": ("2024-01-05", "2024-01-05", "grid")},
                persist_daily_state=True)
        assert con.execute("SELECT count(*) FROM fact_signal").fetchone() == (0,)
    finally:
        con.close()


def test_latest_position_snapshot_requires_preceding_session_and_valid_state():
    from warehouse.common import latest_daily_position_state

    con = duckdb.connect(":memory:")
    load_curated.apply_ddl(con)
    con.execute("""INSERT INTO dim_variant
        (variant_key, variant_id, source, cleaning_profile, split_adjust, gap_policy,
         ticker_mapping, dq_exclusions, universe_mode)
        VALUES (1, 'v1', 'test', 'raw', false, 'none', false, false, 'survivors')""")
    con.execute("""INSERT INTO dim_date VALUES
        (20240104, '2024-01-04', 2024, 1, 1, 4, 4, true, false),
        (20240105, '2024-01-05', 2024, 1, 1, 5, 5, true, false),
        (20240108, '2024-01-08', 2024, 1, 1, 8, 1, true, false),
        (20240109, '2024-01-09', 2024, 1, 1, 9, 2, true, false)""")
    try:
        con.execute("""INSERT INTO daily_position_snapshots VALUES
            (1, '2024-01-04', 0, 'old'), (1, '2024-01-08', 0, 'future')""")
        with pytest.raises(ValueError, match="incomplete trading calendar"):
            latest_daily_position_state(con, "v1", "2024-01-08")
        con.execute("""INSERT INTO dim_date VALUES
            (20240106, '2024-01-06', 2024, 1, 1, 6, 6, false, false),
            (20240107, '2024-01-07', 2024, 1, 1, 7, 7, false, false)""")
        con.execute("""INSERT INTO dim_variant
            (variant_key, variant_id, source, cleaning_profile, split_adjust, gap_policy,
             ticker_mapping, dq_exclusions, universe_mode)
            VALUES (2, 'v2', 'test', 'raw', false, 'none', false, false, 'survivors')""")
        with pytest.raises(ValueError, match="snapshot missing.*2024-01-05"):
            latest_daily_position_state(con, "v2", "2024-01-08")
        with pytest.raises(ValueError, match="2024-01-05"):
            latest_daily_position_state(con, "v1", "2024-01-08")
        con.execute("INSERT INTO daily_position_snapshots VALUES (1, '2024-01-05', 0, 'prior')")
        assert latest_daily_position_state(con, "v1", "2024-01-08") == (
            date(2024, 1, 5), "prior", [])
        con.execute("""INSERT INTO fact_signal VALUES
            (1, 'A:B', 'p', 20240105, 100, 110, 0.1, NULL, NULL, NULL, 'HOLD', 1, 'prior')""")
        with pytest.raises(ValueError, match="inconsistent"):
            latest_daily_position_state(con, "v1", "2024-01-08")
        con.execute("""INSERT INTO daily_position_state VALUES
            (1, '2024-01-05', 'A:B', 'p', 1, '2023-01-02', '2023-12-29',
             1.25, 100, 110)""")
        con.execute("""UPDATE daily_position_snapshots SET open_count = 1
                       WHERE variant_key = 1 AND state_date = '2024-01-05'""")
        snapshot_date, run_id, states = latest_daily_position_state(con, "v1", "2024-01-08")
        assert snapshot_date == date(2024, 1, 5)
        assert run_id == "prior"
        assert states == [("A:B", "p", 1, date(2023, 1, 2), date(2023, 12, 29),
                           1.25, 100.0, 110.0)]
        con.execute("""UPDATE daily_position_state SET model_hedge_ratio = 'Infinity'
                       WHERE variant_key = 1 AND state_date = '2024-01-05'""")
        with pytest.raises(ValueError, match="inconsistent"):
            latest_daily_position_state(con, "v1", "2024-01-08")
    finally:
        con.close()


def test_scoped_variant_load_quality_and_impact(tmp_path):
    source = tmp_path / "curated"
    con = duckdb.connect(":memory:")
    load_curated.apply_ddl(con)
    con.execute("INSERT INTO dim_sector VALUES (1, 'Technology')")
    con.execute(
        """INSERT INTO dim_security VALUES
           (1, 'TAMD', 'AMD', NULL, 'AMD', 1, '1900-01-01', '9999-12-31', true, NULL),
           (2, 'TNVDA', 'NVDA', NULL, 'NVDA', 1, '1900-01-01', '9999-12-31', true, NULL)"""
    )
    con.execute(
        """INSERT INTO dim_date VALUES
           (20240610, '2024-06-10', 2024, 2, 6, 10, 1, true, false),
           (20240611, '2024-06-11', 2024, 2, 6, 11, 2, true, false)"""
    )
    con.execute(
        """INSERT INTO dim_variant
           (variant_key, variant_id, source, cleaning_profile, split_adjust, gap_policy,
            ticker_mapping, dq_exclusions, universe_mode)
           VALUES (1, 'before', 'test', 'raw', false, 'none', false, false, 'survivors'),
                  (2, 'after', 'test', 'clean', false, 'none', false, false, 'survivors')"""
    )
    fs, fe, ts, te = "2024-06-03", "2024-06-10", "2024-06-11", "2024-06-11"
    scope = {
        "pair_funnel": (fs, fe, None),
        "pair_stats": (fs, fe, None),
        "signals": (ts, te, "grid"),
        "backtest": (ts, te, "grid"),
    }
    common = "'AMD:NVDA' AS pair_id"
    frames = {
        "pair_funnel": f"""{common}, 'AMD' AS ticker_a, 'NVDA' AS ticker_b,
            'Technology' AS sector, DATE '{fs}' AS formation_start, DATE '{fe}' AS formation_end,
            250 AS n_obs, '{{stage}}' AS stage_reached, NULL::VARCHAR AS reject_reason,
            NULL::VARCHAR AS reject_detail, 0.9 AS corr, 0.01 AS coint_pvalue,
            0.8 AS corr_threshold, 0.05 AS coint_threshold""",
        "pair_stats": f"""{common}, 'AMD' AS ticker_a, 'NVDA' AS ticker_b,
            DATE '{fs}' AS formation_start, DATE '{fe}' AS formation_end, 250 AS n_obs,
            0.9 AS corr, 1.0 AS hedge_ratio, 0.0 AS intercept, 0.01 AS coint_pvalue,
            5.0 AS half_life, 0.0 AS spread_mean, 1.0 AS spread_std""",
        "signals": f"""{common}, 'lb60_in2.0_out0.5' AS param_set_id, DATE '{ts}' AS trade_date,
            100.0 AS price_a, 110.0 AS price_b, 0.1 AS spread, 0.0 AS spread_mean,
            1.0 AS spread_std, 0.1 AS zscore, 'HOLD' AS signal, 0 AS position""",
        "backtest": f"""{common}, 'lb60_in2.0_out0.5' AS param_set_id, 60 AS lookback,
            2.0 AS entry_z, 0.5 AS exit_z, DATE '{ts}' AS test_start, DATE '{te}' AS test_end,
            1 AS n_days, 0 AS n_trades, 0 AS days_in_market, 0.0 AS total_return,
            1.0 AS sharpe, 0.0 AS max_drawdown, 0.0 AS worst_day""",
    }
    try:
        for variant, stage in (("before", "same_sector"), ("after", "traded")):
            for table, select in frames.items():
                start, end, suffix = scope[table]
                directory = Path(window_path(str(source), table, variant, start, end, suffix))
                directory.mkdir(parents=True, exist_ok=True)
                path = (directory / "part-000.parquet").as_posix()
                con.execute(f"COPY (SELECT {select.format(stage=stage)}) TO '{path}' (FORMAT PARQUET)")
            for attempt in ("first", "repeat"):
                result = load_curated.run(
                    con, load_curated._NoMeta(), f"{variant}-{attempt}", variant,
                    load_curated.ORDER, str(source), window_scope=scope,
                )
                assert all(row[0] == 1 and row[2] == 1 for row in result.values())
            assert run_checks(con, variant, Mock(), f"{variant}-quality") == 4
        assert [con.execute(f"SELECT count(*) FROM {load_curated.TABLES[t][0]}").fetchall()[0][0]
                for t in load_curated.ORDER] == [2, 2, 2, 2]
        issues = pd.DataFrame([{
            "result_id": 1, "variant_id": "before", "check_name": "split",
            "ticker": "NVDA", "date_from": date(2024, 6, 10), "date_to": date(2024, 6, 10),
        }])
        impact = compute(con, issues, "before", "after")
        assert impact[["pair_id", "stage_affected", "verdict_changed"]].values.tolist() == [
            ["AMD:NVDA", "screening", True]
        ]
    finally:
        con.close()
