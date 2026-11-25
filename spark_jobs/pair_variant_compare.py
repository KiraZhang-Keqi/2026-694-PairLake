"""#42: Finalize pair verdicts and compare audited outcomes across variants.

The curated funnel retains one row per same-sector pair per variant. A pair
missing in a variant is explicitly ABSENT, never silently called rejected.
"""

DEFAULT_PARAM_SET = "lb60_in2.0_out0.5"


def finalize_funnel(funnel, signals, backtests, *, default_param=DEFAULT_PARAM_SET):
    """Convert an intermediate #40 funnel into the curated final funnel.

    A cointegrated pair is 'traded' only when the default parameter setting
    generated >=1 entry AND a complete default-parameter backtest exists.
    A cointegrated pair without an entry is 'no_signal'. Missing results are
    pipeline errors rather than fabricated verdicts.
    """
    from pyspark.sql import functions as F

    keys = ["variant_id", "run_id", "pair_id"]
    for name, df, required in (
        ("funnel", funnel, set(keys + ["formation_end", "stage_reached", "reject_reason"])),
        ("signals", signals, set(keys + ["param_set_id", "trade_date", "signal"])),
        ("backtests", backtests, set(keys + ["param_set_id", "n_days", "n_trades"])),
    ):
        missing = required - set(df.columns)
        if missing:
            raise ValueError(f"{name} missing columns: {sorted(missing)}")
    if funnel.groupBy("variant_id", "pair_id", "formation_end").count().filter("count > 1").limit(1).count():
        raise ValueError("duplicate final funnel keys")
    if signals.groupBy(*keys, "param_set_id", "trade_date").count().filter("count > 1").limit(1).count():
        raise ValueError("duplicate signal rows")
    if backtests.groupBy(*keys, "param_set_id", "test_start").count().filter("count > 1").limit(1).count():
        raise ValueError("duplicate backtest rows")

    eligible = funnel.filter((F.col("stage_reached") == "cointegrated") & F.col("reject_reason").isNull())
    if eligible.groupBy(*keys).count().filter("count > 1").limit(1).count():
        raise ValueError("multiple formation windows per eligible pair")

    default_signals = signals.filter(F.col("param_set_id") == default_param)
    signal_info = default_signals.groupBy(*keys).agg(
        F.count("trade_date").alias("_signal_days"),
        F.sum(F.when(F.col("signal").isin("LONG_SPREAD", "SHORT_SPREAD"), 1).otherwise(0)).alias("_entries"),
    )
    default_backtests = backtests.filter(F.col("param_set_id") == default_param)
    backtest_info = default_backtests.select(*keys, F.col("n_days").alias("_backtest_days"),
                                             F.col("n_trades").alias("_backtest_entries"))
    if backtest_info.groupBy(*keys).count().filter("count > 1").limit(1).count():
        raise ValueError("multiple default backtests per pair")

    e = (eligible.select(*keys).join(signal_info, keys, "left")
         .join(backtest_info, keys, "left"))
    if e.filter(F.col("_signal_days").isNull() | F.col("_backtest_days").isNull() |
                (F.col("_signal_days") != F.col("_backtest_days")) |
                (F.col("_entries") != F.col("_backtest_entries"))).limit(1).count():
        raise ValueError("cointegrated pair missing or inconsistent default signals/backtest")

    decision = e.select(*keys, F.col("_entries").alias("_default_entries"))
    out = funnel.join(decision, keys, "left")
    success = ((F.col("stage_reached") == "cointegrated") &
               F.col("reject_reason").isNull())
    out = (out.withColumn("stage_reached", F.when(success & (F.col("_default_entries") > 0), "traded")
                          .otherwise(F.col("stage_reached")))
           .withColumn("reject_reason", F.when(success & (F.col("_default_entries") == 0), "no_signal")
                       .otherwise(F.col("reject_reason")))
           .withColumn("reject_detail", F.when(success & (F.col("_default_entries") == 0),
                        F.lit(f"no entry with default param_set_id={default_param}"))
                       .otherwise(F.col("reject_detail")))
           .drop("_default_entries"))
    if out.filter(F.col("reject_reason").isNull() != (F.col("stage_reached") == "traded")).limit(1).count():
        raise ValueError("final funnel verdict contract violated")
    return out


def compare_variants(funnel, backtests, variant_ids, *, param_grid=None):
    """Return long-form comparison with explicit ABSENT status for missing pairs.

    Grain: (pair_id, variant_id, param_set_id) for each pair present in any
    registered variant and each requested parameter. The pair's final verdict
    is unchanged across parameter rows; metrics are parameter-specific.
    ``verdict_changed`` indicates at least two *distinct* variant verdicts.
    """
    from pyspark.sql import functions as F
    from spark_jobs.pair_backtest import PARAM_GRID
    from spark_jobs.pair_signals import validate_params

    vids = list(variant_ids)
    if not vids or len(set(vids)) != len(vids):
        raise ValueError("variant_ids must contain unique registered variants")
    grid = validate_params(PARAM_GRID if param_grid is None else param_grid)
    spark = funnel.sparkSession
    vdf = spark.createDataFrame([(v,) for v in vids], "variant_id string")
    gdf = spark.createDataFrame(grid, "lookback int, entry_z double, exit_z double, param_set_id string")
    funnel_fields = {"variant_id", "pair_id", "stage_reached", "reject_reason", "run_id", "formation_end"}
    missing = funnel_fields - set(funnel.columns)
    if missing:
        raise ValueError(f"funnel missing columns: {sorted(missing)}")
    bfields = {"variant_id", "pair_id", "param_set_id", "test_start", "n_trades", "total_return", "sharpe", "max_drawdown", "worst_day"}
    missing = bfields - set(backtests.columns)
    if missing:
        raise ValueError(f"backtests missing columns: {sorted(missing)}")

    f = funnel.join(vdf, "variant_id", "inner")
    b = backtests.join(vdf, "variant_id", "inner")
    if f.groupBy("variant_id", "pair_id").count().filter("count > 1").limit(1).count():
        raise ValueError("multiple funnel rows for variant/pair (use one formation window)")
    if b.groupBy("variant_id", "pair_id", "param_set_id").count().filter("count > 1").limit(1).count():
        raise ValueError("multiple backtests per variant/pair/parameter")
    if b.select("param_set_id").distinct().join(gdf.select("param_set_id"), "param_set_id", "left_anti").limit(1).count():
        raise ValueError("unexpected backtest parameter identifier")

    # A pair can be missing from a variant because its universe excludes a
    # security. Preserve that distinction explicitly.
    every_pair = f.select("pair_id").distinct()
    skeleton = every_pair.crossJoin(F.broadcast(vdf)).crossJoin(F.broadcast(gdf))
    fstatus = f.select("variant_id", "pair_id", "run_id", "formation_end", "stage_reached", "reject_reason")
    metrics = b.select("variant_id", "pair_id", "param_set_id", "test_start", "n_trades",
                       "total_return", "sharpe", "max_drawdown", "worst_day")
    out = (skeleton.join(fstatus, ["variant_id", "pair_id"], "left")
           .join(metrics, ["variant_id", "pair_id", "param_set_id"], "left")
           .withColumn("present_in_variant", F.col("stage_reached").isNotNull())
           .withColumn("verdict", F.when(~F.col("present_in_variant"), F.lit("absent_from_variant"))
                       .when(F.col("stage_reached") == "traded", F.lit("traded"))
                       .otherwise(F.coalesce(F.col("reject_reason"), F.lit("incomplete")))))
    # A 'traded' pair needs a backtest for every parameter, including those
    # with 0 entries. All rows with metrics must correspond to actual pairs.
    if out.filter((F.col("stage_reached") == "traded") & F.col("test_start").isNull()).limit(1).count():
        raise ValueError("traded pair missing parameter-grid backtest")
    if out.filter(~F.col("present_in_variant") & F.col("test_start").isNotNull()).limit(1).count():
        raise ValueError("backtest exists for absent pair")
    # Comparison is scoped to the *same* pair and parameter setting.
    changes = (out.groupBy("pair_id", "param_set_id")
               .agg(F.countDistinct("verdict").alias("_n_verdicts")))
    return (out.join(changes, ["pair_id", "param_set_id"])
            .withColumn("verdict_changed", F.col("_n_verdicts") > 1)
            .drop("_n_verdicts"))
