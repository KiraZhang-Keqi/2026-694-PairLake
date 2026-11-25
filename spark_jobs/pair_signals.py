"""#42: Rolling log-spread z-scores and close-of-day trading signals.

Read the approved `docs/contracts/curated.md` before changing conventions.
The recorded `position` applies at the close; #43 MUST lag it one day for P&L.
The source issue text uses level spreads, but the signed curated contract uses
log-price spreads. This module follows the approved curated contract.

Example:
  python -m spark_jobs.pair_signals --variant yf_clean_survivors \
    --formation-start 2022-01-03 --formation-end 2022-12-30 \
    --test-start 2023-01-03 --test-end 2023-12-29
"""

import argparse
import math
import time

# A single default config for #42; #43 can pass a full parameter grid.
DEFAULT_PARAMS = ((60, 2.0, 0.5),)

SIGNALS_SCHEMA = """
 variant_id string, run_id string, pair_id string, param_set_id string,
 trade_date date, price_a double, price_b double, spread double,
 spread_mean double, spread_std double, zscore double,
 signal string, position tinyint
"""


def param_set_id(lookback, entry_z, exit_z):
    return f"lb{int(lookback)}_in{float(entry_z):.1f}_out{float(exit_z):.1f}"


def validate_params(params):
    if not params:
        raise ValueError("parameter grid must not be empty")
    output = []
    for lookback, entry, exit_ in params:
        if int(lookback) != lookback or lookback < 2:
            raise ValueError("lookback must be integer >= 2")
        if not (math.isfinite(entry) and math.isfinite(exit_)) or not (0 <= exit_ < entry):
            raise ValueError("need finite 0 <= exit_z < entry_z")
        output.append((int(lookback), float(entry), float(exit_), param_set_id(lookback, entry, exit_)))
    if len({v[3] for v in output}) != len(output):
        raise ValueError("duplicate param_set_id")
    return output


def assign_positions(pdf, *, entry_z, exit_z):
    """Pure pandas state machine. Only valid completed daily z-scores can trade.

    Entries happen only while flat. A position is held until |z| < exit_z;
    there are no instantaneous flips from long to short (or vice versa).
    """
    import numpy as np
    result = pdf.sort_values("trade_date").copy()
    position = 0
    signals, positions = [], []
    for z in result["zscore"].to_numpy():
        signal = "HOLD"
        if np.isfinite(z):
            if position != 0:
                if abs(z) < exit_z:
                    position = 0
                    signal = "EXIT"
            elif z < -entry_z:
                position = 1
                signal = "LONG_SPREAD"
            elif z > entry_z:
                position = -1
                signal = "SHORT_SPREAD"
        signals.append(signal)
        positions.append(position)
    result["signal"] = signals
    result["position"] = np.asarray(positions, dtype=np.int8)
    return result


def run_signals(prices, pair_stats, *, variant_id, test_start, test_end,
                params=DEFAULT_PARAMS):
    """Generate the #42 curated signals Spark DataFrame.

    All prices are the specified variant's positive staging adj_close values.
    Rolling statistics use only test-window rows up to and INCLUDING the
    current close. The position is recorded at that close; there is NO P&L here.
    """
    from pyspark.sql import functions as F, Window

    settings = validate_params(params)
    if test_start > test_end:
        raise ValueError("test_start must not exceed test_end")
    required_stats = {"variant_id", "run_id", "pair_id", "ticker_a", "ticker_b",
                      "formation_end", "hedge_ratio"}
    required_prices = {"variant_id", "ticker", "trade_date", "adj_close"}
    if not required_stats.issubset(set(pair_stats.columns)):
        raise ValueError(f"pair_stats missing columns: {sorted(required_stats - set(pair_stats.columns))}")
    if not required_prices.issubset(set(prices.columns)):
        raise ValueError(f"prices missing columns: {sorted(required_prices - set(prices.columns))}")

    stats = pair_stats.filter(F.col("variant_id") == variant_id)
    if stats.filter(F.col("formation_end") >= F.lit(test_start).cast("date")).limit(1).count():
        raise ValueError("test_start must be later than every formation_end")
    if stats.groupBy("variant_id", "pair_id").count().filter("count > 1").limit(1).count():
        raise ValueError("multiple formation windows per pair are not supported by signals grain")
    if stats.filter(F.col("ticker_a") >= F.col("ticker_b")).limit(1).count():
        raise ValueError("invalid pair order")
    if stats.groupBy("variant_id", "pair_id", "formation_end").count().filter("count > 1").limit(1).count():
        raise ValueError("duplicate pair_stats keys")
    if stats.filter(F.col("hedge_ratio").isNull() | F.isnan("hedge_ratio")).limit(1).count():
        raise ValueError("invalid hedge ratio")

    p = (prices.filter(F.col("variant_id") == variant_id)
         .filter(F.col("trade_date").between(test_start, test_end))
         .select("ticker", "trade_date", "adj_close"))
    if p.filter(F.col("trade_date").isNull() | F.col("adj_close").isNull() |
                F.isnan("adj_close") | (F.col("adj_close") <= 0)).limit(1).count():
        raise ValueError("invalid test-window prices")
    if p.groupBy("ticker", "trade_date").count().filter("count > 1").limit(1).count():
        raise ValueError("duplicate ticker-date test prices")
    a, b, s = p.alias("a"), p.alias("b"), stats.alias("s")
    joined = (s.join(a, F.col("s.ticker_a") == F.col("a.ticker"))
              .join(b, (F.col("s.ticker_b") == F.col("b.ticker")) &
                    (F.col("a.trade_date") == F.col("b.trade_date")))
              .select(F.col("s.variant_id"), F.col("s.run_id"), F.col("s.pair_id"),
                      F.col("a.trade_date"), F.col("a.adj_close").alias("price_a"),
                      F.col("b.adj_close").alias("price_b"), F.col("s.hedge_ratio")))
    # Never silently produce zero signal rows for a cointegrated pair.
    missing = (stats.select("pair_id").distinct()
               .join(joined.select("pair_id").distinct(), "pair_id", "left_anti"))
    if missing.limit(1).count():
        raise ValueError("cointegrated pair missing aligned test prices")

    joined = joined.withColumn(
        "spread", F.log("price_a") - F.col("hedge_ratio") * F.log("price_b"))
    spark = prices.sparkSession
    grid = spark.createDataFrame(settings, "lookback int, entry_z double, exit_z double, param_set_id string")
    expanded = joined.crossJoin(F.broadcast(grid))
    w = (Window.partitionBy("variant_id", "pair_id", "param_set_id")
         .orderBy("trade_date"))
    # Window frame size is parameter-dependent; group by lookback so rowsBetween
    # receives the literal integer Spark requires.
    subsets = []
    for lookback in sorted({p[0] for p in settings}):
        part = expanded.where(F.col("lookback") == lookback)
        rolling = w.rowsBetween(1 - lookback, 0)
        part = (part.withColumn("rolling_n", F.count("spread").over(rolling))
                .withColumn("spread_mean", F.when(F.col("rolling_n") == lookback,
                              F.avg("spread").over(rolling)))
                .withColumn("spread_std", F.when(F.col("rolling_n") == lookback,
                              F.stddev_samp("spread").over(rolling))))
        part = part.withColumn("zscore", F.when(F.col("spread_std") > 0,
                                               (F.col("spread") - F.col("spread_mean")) /
                                               F.col("spread_std")))
        subsets.append(part)
    result = subsets[0]
    for part in subsets[1:]:
        result = result.unionByName(part)

    def apply_state(pdf):
        first = pdf.iloc[0]
        out = assign_positions(pdf, entry_z=float(first["entry_z"]),
                               exit_z=float(first["exit_z"]))
        fields = ["variant_id", "run_id", "pair_id", "param_set_id", "trade_date",
                  "price_a", "price_b", "spread", "spread_mean", "spread_std",
                  "zscore", "signal", "position"]
        return out[fields]

    return result.groupBy("variant_id", "pair_id", "param_set_id").applyInPandas(
        apply_state, schema=SIGNALS_SCHEMA)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--variant", required=True)
    parser.add_argument("--formation-start", required=True)
    parser.add_argument("--formation-end", required=True)
    parser.add_argument("--test-start", required=True)
    parser.add_argument("--test-end", required=True)
    parser.add_argument("--lookback", type=int, default=60)
    parser.add_argument("--entry-z", type=float, default=2.0)
    parser.add_argument("--exit-z", type=float, default=0.5)
    parser.add_argument("--prices-root", default="s3a://lake/processed/prices")
    parser.add_argument("--curated-root", default="s3a://lake/curated")
    args = parser.parse_args(argv)
    from spark_jobs.common.spark import get_spark
    from spark_jobs.common.curated import read_window, write_window

    spark = get_spark("pairlake-pair-signals")
    try:
        start = time.perf_counter()
        price_root, curated_root = args.prices_root.rstrip("/"), args.curated_root.rstrip("/")
        prices = (spark.read.option("basePath", price_root)
                  .parquet(f"{price_root}/variant_id={args.variant}/"))
        stats = read_window(spark, curated_root, "pair_stats", args.variant,
                            args.formation_start, args.formation_end)
        signals = run_signals(prices, stats, variant_id=args.variant,
                              test_start=args.test_start, test_end=args.test_end,
                              params=((args.lookback, args.entry_z, args.exit_z),))
        write_window(
            signals, curated_root, "signals", args.variant,
            args.test_start, args.test_end,
            suffix=f"params-{param_set_id(args.lookback, args.entry_z, args.exit_z)}")
        print(f"variant={args.variant} signals={signals.count()} elapsed_s={time.perf_counter()-start:.2f}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
