"""Issue #42: pure state-machine and Spark signal-contract tests."""
from datetime import date, timedelta
from unittest.mock import MagicMock

import numpy as np
import pandas as pd
import pytest

from spark_jobs.pair_signals import (
    assign_positions, main as signals_main, param_set_id, run_signals, validate_params,
)


def test_signal_state_machine_no_lookahead_or_automatic_flip():
    values = [None, -2.4, -2.1, 0.2, 2.6, 2.8, 0.1, -2.7]
    df = pd.DataFrame({"trade_date": pd.date_range("2023-01-01", periods=len(values)),
                       "zscore": values})
    result = assign_positions(df, entry_z=2.0, exit_z=0.5)
    assert result.signal.tolist() == ["HOLD", "LONG_SPREAD", "HOLD", "EXIT",
                                       "SHORT_SPREAD", "HOLD", "EXIT", "LONG_SPREAD"]
    assert result.position.tolist() == [0, 1, 1, 0, -1, -1, 0, 1]
    assert result.iloc[1].position == 1  # position at the day's close, not P&L today


def test_parameter_identifiers_and_validation():
    assert param_set_id(60, 2, .5) == "lb60_in2.0_out0.5"
    assert len(validate_params(((30, 1.5, 0), (60, 2, .5)))) == 2
    with pytest.raises(ValueError, match="duplicate"):
        validate_params(((60, 2.0, 0.5), (60, 2.0, 0.5)))
    with pytest.raises(ValueError, match="entry_z"):
        validate_params(((60, 1.5, 1.5),))


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession
    s = (SparkSession.builder.master("local[2]").appName("PairLake-42")
         .config("spark.ui.enabled", "false")
         .config("spark.sql.shuffle.partitions", "2").getOrCreate())
    yield s
    s.stop()


def _fixtures(spark):
    rng = np.random.default_rng(42)
    days = 22
    dates = [date(2023, 1, 2) + timedelta(days=i) for i in range(days)]
    x = np.cumsum(rng.normal(0, 0.03, days)) + 4.5
    noise = np.array([0] * 10 + [0.1, 0.2, 0.3, 0.2, -0.1, -.3, -.2, 0.0, 0.1, .2, .2, .1])
    y = 1.0 + 1.2 * x + noise
    rows = [(ticker, day, float(price), "v1")
            for ticker, series in (("A", np.exp(y)), ("B", np.exp(x)))
            for day, price in zip(dates, series)]
    prices = spark.createDataFrame(rows, "ticker string, trade_date date, adj_close double, variant_id string")
    stats = spark.createDataFrame(
        [("v1", "run42", "A:B", "A", "B", date(2022, 12, 30), 1.2)],
        "variant_id string, run_id string, pair_id string, ticker_a string, ticker_b string, formation_end date, hedge_ratio double")
    return prices, stats, dates


def test_spark_rolling_window_and_schema(spark):
    prices, stats, dates = _fixtures(spark)
    output = run_signals(prices, stats, variant_id="v1", test_start=str(dates[0]),
                         test_end=str(dates[-1]), params=((5, 1.5, 0.5),))
    result = output.orderBy("trade_date").collect()
    assert len(result) == len(dates)
    assert set(result[0].asDict()) == {"variant_id", "run_id", "pair_id", "param_set_id",
                                       "trade_date", "price_a", "price_b", "spread",
                                       "spread_mean", "spread_std", "zscore", "signal", "position"}
    assert all(r.signal == "HOLD" and r.position == 0 and r.zscore is None for r in result[:4])
    # The first ten observations have a constant spread.
    # A zero rolling standard deviation means the z-score is undefined.
    assert result[4].zscore is None

    for i in range(4, len(result)):
        trailing = np.array([
            r.spread for r in result[i - 4:i + 1]
        ])

        expected_mean = float(trailing.mean())
        expected_std = float(trailing.std(ddof=1))

        assert result[i].spread_mean == pytest.approx(
            expected_mean, abs=1e-9
        )

        assert result[i].spread_std == pytest.approx(
            expected_std, abs=1e-9
        )

        if i < 10:
            # Constant spread: no valid z-score or trading signal.
            assert result[i].zscore is None
            assert result[i].signal == "HOLD"
            assert result[i].position == 0
        else:
            assert expected_std > 0

            expected_zscore = (
                result[i].spread - expected_mean
            ) / expected_std

            assert result[i].zscore == pytest.approx(
                expected_zscore, abs=1e-8
            )

    assert all(r.variant_id == "v1" and r.run_id == "run42" for r in result)
    assert all(r.position in [-1, 0, 1] for r in result)


def test_signals_parquet_roundtrip(spark, tmp_path):
    prices, stats, dates = _fixtures(spark)
    output = run_signals(prices, stats, variant_id="v1", test_start=str(dates[0]),
                         test_end=str(dates[-1]), params=((5, 1.5, 0.5),))
    path = tmp_path / "signals"
    output.write.mode("overwrite").parquet(str(path))
    loaded = spark.read.parquet(str(path))
    assert loaded.count() == len(dates)
    assert loaded.select("variant_id", "pair_id", "param_set_id", "trade_date").distinct().count() == len(dates)
    assert loaded.filter("position not in (-1,0,1)").count() == 0


def test_rejects_bad_source_data(spark):
    prices, stats, dates = _fixtures(spark)
    dup = prices.unionByName(prices.limit(1))
    with pytest.raises(ValueError, match="duplicate ticker-date"):
        run_signals(dup, stats, variant_id="v1", test_start=str(dates[0]), test_end=str(dates[-1]))
    with pytest.raises(ValueError, match="formation_end"):
        run_signals(prices, stats, variant_id="v1", test_start="2022-12-29", test_end="2023-01-10")


def test_main_reads_formation_stats_and_writes_parameter_window(monkeypatch):
    import spark_jobs.common.curated as curated
    import spark_jobs.common.spark as spark_module
    import spark_jobs.pair_signals as signals

    frame = MagicMock()
    frame.count.return_value = 5
    spark = MagicMock()
    spark.read.option.return_value.parquet.return_value = frame
    read_window = MagicMock(return_value=frame)
    write_window = MagicMock()

    monkeypatch.setattr(spark_module, "get_spark", lambda _name: spark)
    monkeypatch.setattr(curated, "read_window", read_window)
    monkeypatch.setattr(curated, "write_window", write_window)
    monkeypatch.setattr(signals, "run_signals", lambda *_args, **_kwargs: frame)

    signals_main([
        "--variant", "v1",
        "--formation-start", "2022-01-03",
        "--formation-end", "2022-12-30",
        "--test-start", "2023-01-03",
        "--test-end", "2023-12-29",
        "--lookback", "60",
        "--entry-z", "2.0",
        "--exit-z", "0.5",
    ])

    root = "s3a://lake/curated"
    read_window.assert_called_once_with(
        spark, root, "pair_stats", "v1", "2022-01-03", "2022-12-30")
    write_window.assert_called_once_with(
        frame, root, "signals", "v1", "2023-01-03", "2023-12-29",
        suffix="params-lb60_in2.0_out0.5")
