"""#42 (consolidated #43): Contract-aligned parameter-grid pairs backtest.

Daily return at t uses *yesterday's close* position. No fees are applied:
the approved curated contract specifies gross P&L only. The 0.0 exit
threshold retains the existing strict |z| < exit_z signal convention;
confirm with the team before final merge.

Example (Spark + S3A configured):
 python -m spark_jobs.pair_backtest --variant yf_clean_survivors \
   --formation-start 2022-01-03 --formation-end 2022-12-30 \
   --test-start 2023-01-03 --test-end 2023-12-29
"""
import argparse
import math
import time

PARAM_GRID = tuple((lb, entry, exit_)
                   for lb in (30, 60, 90)
                   for entry in (1.5, 2.0, 2.5)
                   for exit_ in (0.0, 0.5))

BACKTEST_SCHEMA = """
 variant_id string, run_id string, pair_id string, param_set_id string,
 lookback int, entry_z double, exit_z double,
 test_start date, test_end date, n_days int, n_trades int,
 days_in_market int, total_return double, sharpe double,
 max_drawdown double, worst_day double
"""


def summarize_path(pdf, hedge_ratio, *, test_start, test_end):
    """Summarize one (variant, run, pair, parameter) daily signal path.

    Input must include trade_date, price_a, price_b, signal, position.
    Return n_days and metrics per the approved curated contract. Days in
    market counts days whose *daily P&L* is exposed (lagged position != 0).
    """
    import numpy as np
    import pandas as pd

    if pdf.empty:
        raise ValueError("empty signals group")
    p = pdf.sort_values("trade_date").copy()
    if p["trade_date"].duplicated().any():
        raise ValueError("duplicate trade_date in signals group")
    if p[["price_a", "price_b", "position", "signal"]].isnull().any().any():
        raise ValueError("null price, signal, or position")
    a = p["price_a"].to_numpy(dtype=float)
    b = p["price_b"].to_numpy(dtype=float)
    position = p["position"].to_numpy(dtype=float)
    if not (np.all(np.isfinite(a)) and np.all(np.isfinite(b))
            and np.all(a > 0) and np.all(b > 0)):
        raise ValueError("invalid signal prices")
    if not np.all(np.isin(position, [-1, 0, 1])):
        raise ValueError("position must be -1, 0, or 1")
    beta = float(hedge_ratio)
    if not math.isfinite(beta):
        raise ValueError("nonfinite hedge_ratio")
    # First test day has no preceding test-day position or return.
    # Signals record positions at the close. Avoid look-ahead by lagging.
    previous_position = np.r_[0.0, position[:-1]]
    ret_a = np.r_[0.0, a[1:] / a[:-1] - 1.0]
    ret_b = np.r_[0.0, b[1:] / b[:-1] - 1.0]
    pnl = previous_position * (ret_a - beta * ret_b) / (1.0 + abs(beta))
    if not np.all(np.isfinite(pnl)):
        raise ValueError("nonfinite daily P&L")
    # Stable compounding via product: negative equity is possible in this
    # simplified daily-return model and is not silently clipped.
    equity = np.cumprod(1.0 + pnl)
    peak = np.maximum.accumulate(np.r_[1.0, equity])[1:]
    drawdown = equity / peak - 1.0
    std = float(np.std(pnl, ddof=1)) if len(pnl) > 1 else 0.0
    sharpe = float(np.mean(pnl) / std * np.sqrt(252.0)) if std > 0 else None
    entries = p["signal"].isin(["LONG_SPREAD", "SHORT_SPREAD"]).sum()
    return dict(
        test_start=pd.to_datetime(test_start).date(),
        test_end=pd.to_datetime(test_end).date(),
        n_days=int(len(p)), n_trades=int(entries),
        days_in_market=int(np.count_nonzero(previous_position)),
        total_return=float(equity[-1] - 1.0), sharpe=sharpe,
        max_drawdown=float(np.min(drawdown)), worst_day=float(np.min(pnl)),
    )


def run_backtest(signals, pair_stats, *, variant_id, test_start, test_end,
                 params=PARAM_GRID):
    """Return Spark backtest results for precomputed signals and pair_stats.

    Signals must already contain *all* requested parameter combinations,
    produced by run_signals(..., params=PARAM_GRID). This function never
    invents a missing grid combination.
    """
    from pyspark.sql import functions as F
    from spark_jobs.pair_signals import validate_params
    import pandas as pd

    settings = validate_params(params)
    required_signals = {"variant_id", "run_id", "pair_id", "param_set_id",
                        "trade_date", "price_a", "price_b", "signal", "position"}
    required_stats = {"variant_id", "run_id", "pair_id", "hedge_ratio"}
    for name, frame, required in (("signals", signals, required_signals),
                                  ("pair_stats", pair_stats, required_stats)):
        missing = required - set(frame.columns)
        if missing:
            raise ValueError(f"{name} missing columns: {sorted(missing)}")
    if str(test_start) > str(test_end):
        raise ValueError("test_start after test_end")
    s = signals.filter(F.col("variant_id") == variant_id)
    stats = pair_stats.filter(F.col("variant_id") == variant_id)
    if stats.groupBy("variant_id", "run_id", "pair_id").count().filter("count > 1").limit(1).count():
        raise ValueError("duplicate pair_stats join key")
    if s.groupBy("variant_id", "run_id", "pair_id", "param_set_id", "trade_date").count().filter("count > 1").limit(1).count():
        raise ValueError("duplicate signal date")
    if s.filter((F.col("trade_date") < F.lit(test_start).cast("date")) |
                (F.col("trade_date") > F.lit(test_end).cast("date"))).limit(1).count():
        raise ValueError("signal dates outside requested test window")
    # Validate that all signals have their corresponding formation-window beta.
    keys = ["variant_id", "run_id", "pair_id"]
    missing_stats = s.select(*keys).distinct().join(stats.select(*keys), keys, "left_anti")
    if missing_stats.limit(1).count():
        raise ValueError("signals missing matching pair_stats hedge ratio")
    if stats.filter(F.col("hedge_ratio").isNull() | F.isnan("hedge_ratio")).limit(1).count():
        raise ValueError("invalid hedge_ratio")
    # Grid must be exact for each eligible pair. Avoid silently omitting runs.
    spark = signals.sparkSession
    grid = spark.createDataFrame(settings, "lookback int, entry_z double, exit_z double, param_set_id string")
    existing = s.select(*keys, "param_set_id").distinct()
    expected = s.select(*keys).distinct().crossJoin(F.broadcast(grid.select("param_set_id")))
    if expected.join(existing, keys + ["param_set_id"], "left_anti").limit(1).count():
        raise ValueError("one or more parameter combinations missing from signals")
    if existing.join(grid.select("param_set_id"), "param_set_id", "left_anti").limit(1).count():
        raise ValueError("unexpected param_set_id in signals")

    data = (s.join(stats.select(*keys, "hedge_ratio"), keys, "inner")
            .join(F.broadcast(grid), "param_set_id", "inner"))

    def summarize(pdf):
        first = pdf.iloc[0]
        result = summarize_path(pdf, first["hedge_ratio"],
                                test_start=test_start, test_end=test_end)
        return pd.DataFrame([{
            "variant_id": str(first["variant_id"]), "run_id": str(first["run_id"]),
            "pair_id": str(first["pair_id"]), "param_set_id": str(first["param_set_id"]),
            "lookback": int(first["lookback"]),
            "entry_z": float(first["entry_z"]), "exit_z": float(first["exit_z"]),
            **result,
        }])

    out = data.groupBy(*keys, "param_set_id").applyInPandas(summarize, schema=BACKTEST_SCHEMA)
    return out


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--variant", required=True)
    parser.add_argument("--formation-start", required=True)
    parser.add_argument("--formation-end", required=True)
    parser.add_argument("--test-start", required=True)
    parser.add_argument("--test-end", required=True)
    parser.add_argument("--prices-root", default="s3a://lake/processed/prices")
    parser.add_argument("--curated-root", default="s3a://lake/curated")
    args = parser.parse_args(argv)
    from spark_jobs.common.spark import get_spark
    from spark_jobs.common.curated import read_window, write_window
    from spark_jobs.pair_signals import run_signals

    spark = get_spark("pairlake-parameter-grid-backtest")
    try:
        started = time.perf_counter()
        prices_root, root = args.prices_root.rstrip("/"), args.curated_root.rstrip("/")
        prices = (spark.read.option("basePath", prices_root)
                  .parquet(f"{prices_root}/variant_id={args.variant}/"))
        stats = read_window(spark, root, "pair_stats", args.variant,
                            args.formation_start, args.formation_end)
        signals = run_signals(prices, stats, variant_id=args.variant,
                              test_start=args.test_start, test_end=args.test_end,
                              params=PARAM_GRID)
        signals.cache()
        write_window(signals, root, "signals", args.variant,
                     args.test_start, args.test_end, suffix="grid")
        results = run_backtest(signals, stats, variant_id=args.variant,
                               test_start=args.test_start, test_end=args.test_end)
        write_window(results, root, "backtest", args.variant,
                     args.test_start, args.test_end, suffix="grid")
        print(f"variant={args.variant} backtests={results.count()} "
              f"elapsed_s={time.perf_counter()-started:.2f}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
