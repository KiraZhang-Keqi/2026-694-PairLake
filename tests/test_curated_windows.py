"""Focused tests for window-scoped curated output and warehouse replacement."""
from datetime import date, timedelta
from pathlib import Path

import duckdb

from spark_jobs.common.curated import window_path
from warehouse import load_curated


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
