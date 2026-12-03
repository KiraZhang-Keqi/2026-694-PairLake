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


def _position_step(position, zscore, entry_z, exit_z):
    if math.isfinite(zscore):
        if position != 0:
            if abs(zscore) < exit_z:
                return 0, "EXIT"
        elif zscore < -entry_z:
            return 1, "LONG_SPREAD"
        elif zscore > entry_z:
            return -1, "SHORT_SPREAD"
    return position, "HOLD"


def assign_positions(pdf, *, entry_z, exit_z, initial_position=0):
    """Pure pandas state machine. Only valid completed daily z-scores can trade.

    Entries happen only while flat. A position is held until |z| < exit_z;
    there are no instantaneous flips from long to short (or vice versa).
    """
    import numpy as np
    if initial_position not in (-1, 0, 1):
        raise ValueError("initial_position must be -1, 0, or 1")
    result = pdf.sort_values("trade_date").copy()
    position = int(initial_position)
    signals, positions = [], []
    for z in result["zscore"].to_numpy():
        position, signal = _position_step(position, z, entry_z, exit_z)
        signals.append(signal)
        positions.append(position)
    result["signal"] = signals
    result["position"] = np.asarray(positions, dtype=np.int8)
    return result


def assign_positions_across_formations(pdf, *, entry_z, exit_z, initial_position=0,
                                       initial_formation=None, initial_hedge_ratio=None,
                                       expected_trade_dates=None):
    """Choose one model score per day, retaining an open position's formation.

    The input is one pair and parameter with one row per available model/date.
    ``is_current`` identifies the model eligible for a new entry, if any.
    Callers must provide the held model on every day until the position exits.
    """
    import numpy as np
    import pandas as pd

    required = {"trade_date", "formation_start", "formation_end", "hedge_ratio",
                "zscore", "is_current"}
    missing = required - set(pdf.columns)
    if missing:
        raise ValueError(f"formation scores missing columns: {sorted(missing)}")
    for key in ("variant_id", "pair_id", "param_set_id"):
        if key in pdf.columns and (pdf[key].isna().any() or pdf[key].nunique() > 1):
            raise ValueError(f"formation scores must contain one {key}")
    if not (math.isfinite(entry_z) and math.isfinite(exit_z) and 0 <= exit_z < entry_z):
        raise ValueError("need finite 0 <= exit_z < entry_z")
    if initial_position not in (-1, 0, 1):
        raise ValueError("initial_position must be -1, 0, or 1")
    if bool(initial_position) != (initial_formation is not None):
        raise ValueError("an open position requires its original formation")
    if bool(initial_position) != (initial_hedge_ratio is not None):
        raise ValueError("an open position requires its original hedge ratio")

    def formation_key(start, end):
        start, end = pd.Timestamp(start), pd.Timestamp(end)
        if pd.isna(start) or pd.isna(end) or start > end:
            raise ValueError("invalid formation dates")
        return start.date(), end.date()

    held = formation_key(*initial_formation) if initial_formation is not None else None
    position = int(initial_position)
    frames = []
    ratios = {}
    if held is not None:
        beta = float(initial_hedge_ratio)
        if not math.isfinite(beta):
            raise ValueError("invalid initial hedge ratio")
        ratios[held] = beta
    data = pdf.sort_values("trade_date")
    if data["trade_date"].isna().any():
        raise ValueError("null trade date")
    groups = {day: candidates for day, candidates in data.groupby(
        data["trade_date"].map(lambda value: pd.Timestamp(value).date()), sort=True)}
    if expected_trade_dates is None:
        days = sorted(groups)
    else:
        dates = [pd.Timestamp(day) for day in expected_trade_dates]
        if any(pd.isna(day) for day in dates):
            raise ValueError("null expected trade date")
        days = [day.date() for day in dates]
        if len(set(days)) != len(days) or set(groups) - set(days):
            raise ValueError("invalid expected trade dates")
        days.sort()
    for day in days:
        candidates = groups.get(day)
        if candidates is None:
            if position:
                raise ValueError("open position missing its original formation score")
            continue
        models = {}
        current = None
        for _, row in candidates.iterrows():
            key = formation_key(row["formation_start"], row["formation_end"])
            if key[1] >= pd.Timestamp(day).date():
                raise ValueError("formation must end before the trade date")
            if key in models:
                raise ValueError("duplicate formation score for trade date")
            beta = float(row["hedge_ratio"])
            if not math.isfinite(beta):
                raise ValueError("invalid formation hedge ratio")
            if key in ratios and ratios[key] != beta:
                raise ValueError("formation hedge ratio changed")
            ratios[key] = beta
            if not isinstance(row["is_current"], (bool, np.bool_)):
                raise ValueError("is_current must be boolean")
            models[key] = row
            if row["is_current"]:
                if current is not None:
                    raise ValueError("multiple current formations for trade date")
                current = key
        selected = held if position else current
        if selected is None:
            continue
        if selected not in models:
            raise ValueError("open position missing its original formation score")
        row = models[selected].copy()
        zscore = row["zscore"]
        zscore = float("nan") if pd.isna(zscore) else float(zscore)
        position, signal = _position_step(position, zscore, entry_z, exit_z)
        held = selected if position else None
        row["signal"] = signal
        row["position"] = position
        frames.append(row)
    if not frames:
        return data.iloc[0:0].assign(signal=pd.Series(dtype="object"),
                                      position=pd.Series(dtype="int8"))
    result = pd.DataFrame(frames).reset_index(drop=True)
    result["position"] = result["position"].astype(np.int8)
    return result


def run_signals(prices, pair_stats, *, variant_id, test_start, test_end,
                params=DEFAULT_PARAMS, warmup_start=None, initial_positions=None):
    """Generate the #42 curated signals Spark DataFrame.

    All prices are the specified variant's positive staging adj_close values.
    By default rolling statistics use only test-window rows. If warmup_start
    is supplied, earlier observations contribute to rolling statistics, but
    output contains only test rows. Positions start flat unless an explicit
    initial_positions frame supplies the previous close's position by pair and
    parameter.
    The position is recorded at that close; there is NO P&L here.
    """
    from pyspark.sql import functions as F, Window

    settings = validate_params(params)
    if test_start > test_end:
        raise ValueError("test_start must not exceed test_end")
    if warmup_start is not None and warmup_start > test_start:
        raise ValueError("warmup_start must not exceed test_start")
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
         .filter(F.col("trade_date").between(warmup_start or test_start, test_end))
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
               .join(joined.filter(F.col("trade_date") >= F.lit(test_start).cast("date"))
                     .select("pair_id").distinct(), "pair_id", "left_anti"))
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
    result = result.filter(F.col("trade_date") >= F.lit(test_start).cast("date"))
    if initial_positions is not None:
        keys = ["variant_id", "pair_id", "param_set_id"]
        missing_columns = set(keys + ["position"]) - set(initial_positions.columns)
        if missing_columns:
            raise ValueError(f"initial positions missing columns: {sorted(missing_columns)}")
        model_columns = {"model_formation_start", "model_formation_end", "model_hedge_ratio"}
        present_model_columns = model_columns & set(initial_positions.columns)
        if present_model_columns and present_model_columns != model_columns:
            raise ValueError("initial positions require complete formation and hedge-ratio state")
        initial = initial_positions.filter(F.col("variant_id") == variant_id)
        if initial.groupBy(*keys).count().filter("count > 1").limit(1).count():
            raise ValueError("duplicate initial position key")
        if initial.filter(F.col("position").isNull() | ~F.col("position").isin(-1, 0, 1)).limit(1).count():
            raise ValueError("initial position must be -1, 0, or 1")
        if present_model_columns:
            if "formation_start" not in stats.columns:
                raise ValueError("pair_stats missing formation_start for initial position models")
            model_stats = stats.withColumn("_model_present", F.lit(True)).alias("s")
            model = (initial.filter(F.col("position") != 0).alias("i")
                     .join(model_stats, ["variant_id", "pair_id"], "left"))
            invalid_model = model.filter(
                F.col("s._model_present").isNull()
                | F.col("i.model_formation_start").isNull()
                | F.col("i.model_formation_end").isNull()
                | F.col("i.model_hedge_ratio").isNull()
                | ~F.col("i.model_formation_start").eqNullSafe(F.col("s.formation_start"))
                | ~F.col("i.model_formation_end").eqNullSafe(F.col("s.formation_end"))
                | ~F.col("i.model_hedge_ratio").eqNullSafe(F.col("s.hedge_ratio")))
            if invalid_model.limit(1).count():
                raise ValueError("open initial position missing its original formation model")
        missing_initial = (initial.filter(F.col("position") != 0).select(*keys)
                           .join(result.select(*keys).distinct(), keys, "left_anti"))
        if missing_initial.limit(1).count():
            raise ValueError("open initial position missing pair or parameter signal history")
        result = result.join(
            initial.select(*keys, F.col("position").alias("_initial_position")), keys, "left"
        ).fillna({"_initial_position": 0})
    else:
        result = result.withColumn("_initial_position", F.lit(0))

    def apply_state(pdf):
        first = pdf.iloc[0]
        out = assign_positions(pdf, entry_z=float(first["entry_z"]),
                               exit_z=float(first["exit_z"]),
                               initial_position=int(first["_initial_position"]))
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
