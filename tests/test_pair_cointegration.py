"""#40 synthetic tests. Run from repository root with ROS autoload disabled."""
from datetime import date, timedelta
from unittest.mock import MagicMock, call

import numpy as np
import pandas as pd
import pytest
from statsmodels.tsa.stattools import coint

from spark_jobs.pair_cointegration import estimate_pair, main, run_cointegration
from spark_jobs.pair_candidates import screen_pairs


def make_prices(seed=17, days=120):
    rng = np.random.default_rng(seed)
    x = np.cumsum(rng.normal(0, 0.015, days)) + np.log(90)
    # A and B cointegrated; C independent. Positive return correlation for
    # A/B should exceed the screening threshold comfortably.
    noise = rng.normal(0, 0.004, days)
    y = 0.3 + 1.15*x + noise
    z = np.cumsum(rng.normal(0, 0.02, days)) + np.log(150)
    dates = [date(2022, 1, 3) + timedelta(days=i) for i in range(days)]
    return pd.DataFrame({"trade_date": dates, "price_a": np.exp(y),
                         "price_b": np.exp(x), "price_c": np.exp(z)})


@pytest.mark.parametrize("seed", [17, 42, 99])
def test_matches_manual_engle_granger_on_three_pairs(seed):
    df = make_prices(seed)
    got = estimate_pair(df)
    expected = coint(np.log(df.price_a.to_numpy()),
                     np.log(df.price_b.to_numpy()), trend="c", autolag="aic")[1]
    assert got["coint_pvalue"] == pytest.approx(expected, abs=1e-12)
    assert got["hedge_ratio"] == pytest.approx(1.15, abs=0.12)
    assert got["spread_std"] > 0
    assert got["coint_pvalue"] < 0.05


def test_rejects_invalid_prices_and_duplicate_dates():
    df = make_prices()
    bad = df.copy()
    bad.loc[0, "price_a"] = 0
    with pytest.raises(ValueError, match="nonpositive"):
        estimate_pair(bad)
    with pytest.raises(ValueError, match="duplicate"):
        estimate_pair(pd.concat([df, df.iloc[[0]]], ignore_index=True))


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession
    session = (SparkSession.builder.master("local[2]")
               .appName("PairLake-Issue40-Tests")
               .config("spark.ui.enabled", "false")
               .config("spark.sql.shuffle.partitions", "2")
               .getOrCreate())
    yield session
    session.stop()


def test_spark_cointegration_updates_funnel(spark):
    # Directly feed a correlated screening row and verify #40 output grain.
    df = make_prices()
    rows = []
    for i, row in df.iterrows():
        day = row.trade_date
        for ticker, price, prev in [
            ("A", row.price_a, df.price_a.iloc[i-1] if i else None),
            ("B", row.price_b, df.price_b.iloc[i-1] if i else None),
        ]:
            ret = float(price / prev - 1) if prev is not None else None
            rows.append((ticker, day, ret, float(price), "test_variant"))
    prices = spark.createDataFrame(
        rows, ["ticker", "trade_date", "ret_1d", "adj_close", "variant_id"])
    sectors = spark.createDataFrame([("A", "Tech"), ("B", "Tech")],
                                    ["ticker", "sector"])
    funnel, candidates = screen_pairs(
        prices, sectors, variant_id="test_variant", run_id="test40",
        formation_start="2022-01-03",
        formation_end=(date(2022, 1, 3) + timedelta(days=len(df)-1)).isoformat(),
        min_observations=60, corr_threshold=0.4)
    assert candidates.count() == 1
    updated, stats = run_cointegration(prices, funnel, candidates,
                                      variant_id="test_variant", min_observations=60)
    assert updated.count() == 1
    assert stats.count() == 1
    f = updated.first()
    s = stats.first()
    assert f.stage_reached == "cointegrated"
    assert f.reject_reason is None  # interim, finalized in #42/#43
    assert s.coint_pvalue < 0.05
    assert s.hedge_ratio == pytest.approx(1.15, abs=0.12)
    assert s.variant_id == "test_variant"
    assert s.run_id == "test40"

def test_cointegration_parquet_roundtrip(spark, tmp_path):
    """Verify cointegration outputs survive Parquet serialization."""

    df = make_prices(seed=17, days=120)

    rows = []
    for i, row in df.iterrows():
        day = row.trade_date

        for ticker, price, prev in [
            ("A", row.price_a, df.price_a.iloc[i-1] if i else None),
            ("B", row.price_b, df.price_b.iloc[i-1] if i else None),
        ]:
            ret = float(price / prev - 1) if prev is not None else None

            rows.append((
                ticker, day, ret,
                float(price), "test_variant"
            ))

    prices = spark.createDataFrame(
        rows,
        ["ticker", "trade_date", "ret_1d",
         "adj_close", "variant_id"]
    )

    sectors = spark.createDataFrame(
        [("A", "Tech"), ("B", "Tech")],
        ["ticker", "sector"]
    )

    formation_end = (
        date(2022, 1, 3) + timedelta(days=len(df) - 1)
    ).isoformat()

    funnel, candidates = screen_pairs(
        prices,
        sectors,
        variant_id="test_variant",
        run_id="roundtrip40",
        formation_start="2022-01-03",
        formation_end=formation_end,
        corr_threshold=0.4,
        min_observations=60,
    )

    updated, stats = run_cointegration(
        prices,
        funnel,
        candidates,
        variant_id="test_variant",
        min_observations=60,
    )

    # Write the outputs to temporary local Parquet files.
    stats_path = tmp_path / "pair_stats"
    funnel_path = tmp_path / "pair_funnel_cointegration"

    stats.write.mode("overwrite").parquet(str(stats_path))
    updated.write.mode("overwrite").parquet(str(funnel_path))

    # Read the outputs back.
    loaded_stats = spark.read.parquet(str(stats_path))
    loaded_funnel = spark.read.parquet(str(funnel_path))

    assert loaded_stats.count() == 1
    assert loaded_funnel.count() == 1

    s = loaded_stats.first()
    f = loaded_funnel.first()

    # Verify statistical results.
    assert s.pair_id == "A:B"
    assert s.variant_id == "test_variant"
    assert s.run_id == "roundtrip40"
    assert s.coint_pvalue < 0.05
    assert s.hedge_ratio == pytest.approx(1.15, abs=0.12)
    assert np.isfinite(s.intercept)
    assert np.isfinite(s.spread_mean)
    assert s.spread_std > 0
    assert s.half_life is None or s.half_life > 0

    # Verify the updated screening funnel.
    assert f.pair_id == "A:B"
    assert f.variant_id == "test_variant"
    assert f.run_id == "roundtrip40"
    assert f.stage_reached == "cointegrated"
    assert f.reject_reason is None
    assert f.coint_pvalue == pytest.approx(s.coint_pvalue)

    # Verify formation-window metadata.
    assert str(s.formation_start) == "2022-01-03"
    assert str(s.formation_end) == formation_end


@pytest.mark.parametrize(
    ("variant", "formation_start", "formation_end"),
    [
        ("variant_a", "2020-01-02", "2021-12-31"),
        ("variant_b", "2022-01-03", "2023-12-29"),
    ],
)
def test_main_uses_window_scoped_curated_paths(
    monkeypatch, variant, formation_start, formation_end
):
    import spark_jobs.common.curated as curated
    import spark_jobs.common.spark as spark_module
    import spark_jobs.pair_cointegration as cointegration

    frame = MagicMock()
    frame.filter.return_value.limit.return_value.count.return_value = 0
    frame.cache.return_value = frame
    frame.count.return_value = 1

    spark = MagicMock()
    spark.read.option.return_value.parquet.return_value = frame
    read_window = MagicMock(return_value=frame)
    write_window = MagicMock()

    monkeypatch.setattr(spark_module, "get_spark", lambda _name: spark)
    monkeypatch.setattr(curated, "read_window", read_window)
    monkeypatch.setattr(curated, "write_window", write_window)
    monkeypatch.setattr(
        cointegration, "run_cointegration", lambda *_args, **_kwargs: (frame, frame)
    )

    cointegration.main([
        "--variant", variant,
        "--formation-start", formation_start,
        "--formation-end", formation_end,
    ])

    root = "s3a://lake/curated"
    assert read_window.call_args_list == [
        call(spark, root, "pair_funnel_screening", variant,
             formation_start, formation_end),
        call(spark, root, "pair_candidates", variant,
             formation_start, formation_end),
    ]
    assert write_window.call_args_list == [
        call(frame, root, "pair_stats", variant, formation_start, formation_end),
        call(frame, root, "pair_funnel_cointegration", variant,
             formation_start, formation_end),
    ]
