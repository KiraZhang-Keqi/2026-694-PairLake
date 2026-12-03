"""Consolidated Issue #42 backtest: gross P&L, grid, and curated schema."""
from datetime import date, timedelta
from unittest.mock import MagicMock, call

import numpy as np
import pandas as pd
import pytest

from spark_jobs.pair_backtest import (
    PARAM_GRID, main as backtest_main, run_backtest, summarize_path,
)
from spark_jobs.pair_signals import run_signals


def test_grid_exactly_18_unique_combinations():
    assert len(PARAM_GRID) == 18
    assert len(set(PARAM_GRID)) == 18
    assert {x[0] for x in PARAM_GRID} == {30, 60, 90}
    assert {x[1] for x in PARAM_GRID} == {1.5, 2.0, 2.5}
    assert {x[2] for x in PARAM_GRID} == {0.0, 0.5}


def test_pnl_lags_close_position_and_counts_entries():
    dates = pd.date_range("2023-01-02", periods=4)
    # Long opened at close of day 1, exit at close of day 3.
    pdf = pd.DataFrame({
        "trade_date": dates,
        "price_a": [100.0, 110.0, 121.0, 133.1],
        "price_b": [100.0, 100.0, 100.0, 100.0],
        "signal": ["LONG_SPREAD", "HOLD", "EXIT", "HOLD"],
        "position": [1, 1, 0, 0],
    })
    summary = summarize_path(pdf, 1.0, test_start="2023-01-02", test_end="2023-01-05")
    assert summary["n_days"] == 4
    assert summary["n_trades"] == 1
    assert summary["days_in_market"] == 2
    # Returns on days 2 and 3 are each 10% / 2 = 5%.
    assert summary["total_return"] == pytest.approx(1.05 ** 2 - 1)
    assert summary["worst_day"] == 0.0  # first and fourth days flat
    assert summary["max_drawdown"] == 0.0
    assert summary["sharpe"] is not None


def test_negative_return_drawdown_and_flat_sharpe():
    pdf = pd.DataFrame({
        "trade_date": pd.date_range("2023-01-02", periods=3),
        "price_a": [100.0, 80.0, 100.0],
        "price_b": [100.0, 100.0, 100.0],
        "signal": ["LONG_SPREAD", "HOLD", "HOLD"],
        "position": [1, 1, 1],
    })
    r = summarize_path(pdf, 1.0, test_start="2023-01-02", test_end="2023-01-04")
    # P&L: [0, -0.10, +0.125] -> equity [1, 0.9, 1.0125]
    assert r["worst_day"] == pytest.approx(-.1)
    assert r["max_drawdown"] == pytest.approx(-.1)
    assert r["total_return"] == pytest.approx(.0125)
    flat = pdf.assign(signal="HOLD", position=0)
    fr = summarize_path(flat, 1.0, test_start="2023-01-02", test_end="2023-01-04")
    assert fr["sharpe"] is None
    assert fr["total_return"] == 0.0
    assert fr["days_in_market"] == 0


def test_duplicate_trade_dates_block():
    pdf = pd.DataFrame({
        "trade_date": pd.to_datetime(["2023-01-02", "2023-01-02"]),
        "price_a": [100., 101.], "price_b": [100., 101.],
        "position": [0, 1], "signal": ["HOLD", "LONG_SPREAD"],
    })
    with pytest.raises(ValueError, match="duplicate trade_date"):
        summarize_path(pdf, 1., test_start="2023-01-02", test_end="2023-01-03")


def test_carried_position_pnl_uses_previous_prices_and_lagged_hedge_ratio():
    pdf = pd.DataFrame({
        "trade_date": pd.date_range("2024-01-08", periods=4),
        "price_a": [110.0, 121.0, 133.1, 146.41],
        "price_b": [100.0, 110.0, 121.0, 121.0],
        "position": [1, 0, -1, -1],
        "signal": ["HOLD", "EXIT", "SHORT_SPREAD", "HOLD"],
        "hedge_ratio": [1.0, 1.0, 2.0, 2.0],
    })
    result = summarize_path(
        pdf, 2.0, test_start="2024-01-08", test_end="2024-01-11",
        initial_position=1, previous_price_a=100.0, previous_price_b=100.0,
        initial_hedge_ratio=1.0, hedge_ratio_column="hedge_ratio")
    # First day: +5%; second: zero; third: flat; fourth: -10% / 3.
    assert result["total_return"] == pytest.approx(1.05 * (1 - 0.1 / 3) - 1)
    assert result["days_in_market"] == 3
    with pytest.raises(ValueError, match="previous prices"):
        summarize_path(pdf, 2.0, test_start="2024-01-08", test_end="2024-01-10",
                       initial_position=1, initial_hedge_ratio=1.0)
    with pytest.raises(ValueError, match="initial hedge ratio"):
        summarize_path(pdf, 2.0, test_start="2024-01-08", test_end="2024-01-11",
                       initial_position=1, previous_price_a=100, previous_price_b=100,
                       hedge_ratio_column="hedge_ratio")


def test_pnl_uses_previous_close_hedge_ratio_not_current_day_model():
    pdf = pd.DataFrame({
        "trade_date": pd.date_range("2024-01-08", periods=2),
        "price_a": [100.0, 100.0], "price_b": [100.0, 110.0],
        "position": [1, 0], "signal": ["LONG_SPREAD", "EXIT"],
        "hedge_ratio": [1.0, 2.0],
    })
    result = summarize_path(pdf, 2.0, test_start="2024-01-08",
                            test_end="2024-01-09", hedge_ratio_column="hedge_ratio")
    assert result["total_return"] == pytest.approx(-0.05)


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession
    session = (SparkSession.builder.master("local[2]").appName("PairLake-Backtest-42")
               .config("spark.ui.enabled", "false")
               .config("spark.sql.shuffle.partitions", "2").getOrCreate())
    yield session
    session.stop()


def _spark_fixture(spark):
    rng = np.random.default_rng(43)
    n = 105  # Enough for 90-day warm-up plus test signals
    dates = [date(2023, 1, 2) + timedelta(days=i) for i in range(n)]
    x = 4.4 + np.cumsum(rng.normal(0, .025, n))
    spread = 1.0 + np.cumsum(rng.normal(0, .10, n))
    a = np.exp(1.0 + 1.2 * x + spread - 1.0)
    b = np.exp(x)
    rows = [(ticker, dt, float(px), "v1")
            for ticker, series in (("A", a), ("B", b))
            for dt, px in zip(dates, series)]
    prices = spark.createDataFrame(rows, "ticker string, trade_date date, adj_close double, variant_id string")
    stats = spark.createDataFrame(
        [("v1", "run43", "A:B", "A", "B", date(2022, 12, 30), 1.2)],
        "variant_id string, run_id string, pair_id string, ticker_a string, ticker_b string, formation_end date, hedge_ratio double")
    return prices, stats, dates


def test_spark_full_grid_schema_and_parquet(spark, tmp_path):
    prices, stats, dates = _spark_fixture(spark)
    # Full grid is slower than the original single-parameter signals tests.
    signals = run_signals(prices, stats, variant_id="v1",
                          test_start=str(dates[0]), test_end=str(dates[-1]),
                          params=PARAM_GRID)
    out = run_backtest(signals, stats, variant_id="v1",
                       test_start=str(dates[0]), test_end=str(dates[-1]))
    path = tmp_path / "backtest"
    out.write.mode("overwrite").parquet(str(path))
    loaded = spark.read.parquet(str(path))
    assert loaded.count() == 18
    assert loaded.select("variant_id", "pair_id", "param_set_id", "test_start").distinct().count() == 18
    assert {r.lookback for r in loaded.select("lookback").distinct().collect()} == {30, 60, 90}
    assert all(r.n_days == len(dates) for r in loaded.collect())
    assert set(loaded.columns) == {
        "variant_id", "run_id", "pair_id", "param_set_id", "lookback", "entry_z",
        "exit_z", "test_start", "test_end", "n_days", "n_trades",
        "days_in_market", "total_return", "sharpe", "max_drawdown", "worst_day"
    }


def test_main_reads_formation_stats_and_writes_grid_windows(monkeypatch):
    import spark_jobs.common.curated as curated
    import spark_jobs.common.spark as spark_module
    import spark_jobs.pair_backtest as backtest
    import spark_jobs.pair_signals as signals

    frame = MagicMock()
    frame.count.return_value = 18
    frame.cache.return_value = frame
    spark = MagicMock()
    spark.read.option.return_value.parquet.return_value = frame
    read_window = MagicMock(return_value=frame)
    write_window = MagicMock()

    monkeypatch.setattr(spark_module, "get_spark", lambda _name: spark)
    monkeypatch.setattr(curated, "read_window", read_window)
    monkeypatch.setattr(curated, "write_window", write_window)
    monkeypatch.setattr(signals, "run_signals", lambda *_args, **_kwargs: frame)
    monkeypatch.setattr(backtest, "run_backtest", lambda *_args, **_kwargs: frame)

    backtest_main([
        "--variant", "v1",
        "--formation-start", "2022-01-03",
        "--formation-end", "2022-12-30",
        "--test-start", "2023-01-03",
        "--test-end", "2023-12-29",
    ])

    root = "s3a://lake/curated"
    read_window.assert_called_once_with(
        spark, root, "pair_stats", "v1", "2022-01-03", "2022-12-30")
    assert write_window.call_args_list == [
        call(frame, root, "signals", "v1", "2023-01-03", "2023-12-29", suffix="grid"),
        call(frame, root, "backtest", "v1", "2023-01-03", "2023-12-29", suffix="grid"),
    ]


@pytest.mark.parametrize("states", [
    [],
    [("A:B", "lb30_in1.5_out0.0", 1, date(2022, 1, 3),
      date(2022, 12, 30), 1.25, 100.0, 110.0)],
])
def test_daily_main_passes_snapshot_to_signals_without_publishing_unsafe_backtest(monkeypatch, states):
    import sys
    from types import SimpleNamespace
    import warehouse.common as warehouse
    import spark_jobs.common.curated as curated
    import spark_jobs.pair_backtest as backtest
    import spark_jobs.pair_signals as signals

    con, spark, frame, initial = (MagicMock() for _ in range(4))
    spark.createDataFrame.return_value = initial
    spark.read.option.return_value.parquet.return_value = frame
    lookup = MagicMock(return_value=(date(2023, 1, 2), "prior-run", states))
    generate = MagicMock(return_value=frame)
    backtest_run = MagicMock(return_value=frame)
    write = MagicMock()
    monkeypatch.setattr(warehouse, "connect", lambda **_: con)
    monkeypatch.setattr(warehouse, "latest_daily_position_state", lookup)
    monkeypatch.setitem(sys.modules, "spark_jobs.common.spark",
                        SimpleNamespace(get_spark=lambda _: spark))
    monkeypatch.setattr(curated, "read_window", MagicMock(return_value=frame))
    monkeypatch.setattr(curated, "write_window", write)
    monkeypatch.setattr(signals, "run_signals", generate)
    monkeypatch.setattr(backtest, "run_backtest", backtest_run)
    args = ["--variant", "v1", "--formation-start", "2022-01-03",
            "--formation-end", "2022-12-30", "--test-start", "2023-01-03",
            "--test-end", "2023-01-04", "--daily-position-state"]
    if states:
        with pytest.raises(RuntimeError, match="carry-aware backtesting"):
            backtest_main(args)
        write.assert_not_called()
        backtest_run.assert_not_called()
    else:
        backtest_main(args)
        assert write.call_count == 2
        backtest_run.assert_called_once()
    lookup.assert_called_once_with(con, "v1", "2023-01-03")
    con.close.assert_called_once()
    rows, schema = spark.createDataFrame.call_args.args
    assert rows == [("v1", *state) for state in states]
    assert "model_formation_start date" in schema
    assert "model_formation_end date" in schema
    assert "model_hedge_ratio double" in schema
    assert generate.call_args.kwargs["initial_positions"] is initial


def test_daily_main_missing_snapshot_fails_before_spark(monkeypatch):
    import sys
    from types import SimpleNamespace
    import warehouse.common as warehouse

    con = MagicMock()
    spark = MagicMock()
    monkeypatch.setattr(warehouse, "connect", lambda **_: con)
    monkeypatch.setattr(warehouse, "latest_daily_position_state",
                        MagicMock(side_effect=ValueError("snapshot missing")))
    monkeypatch.setitem(sys.modules, "spark_jobs.common.spark",
                        SimpleNamespace(get_spark=spark))
    with pytest.raises(ValueError, match="snapshot missing"):
        backtest_main(["--variant", "v1", "--formation-start", "2022-01-03",
                       "--formation-end", "2022-12-30", "--test-start", "2023-01-03",
                       "--test-end", "2023-01-04", "--daily-position-state"])
    con.close.assert_called_once()
    spark.assert_not_called()
