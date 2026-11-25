"""Issue #40: Engle-Granger cointegration for screened same-sector pairs.

Consumes the intermediate outputs of #39 and partitioned adjusted prices.
Publishes `pair_stats` (only cointegrated pairs) and an *intermediate*
`pair_funnel_cointegration`; the final funnel is completed by #42/#43.

Example:
  python -m spark_jobs.pair_cointegration --variant yf_clean_survivors \
      --formation-start 2019-01-02 --formation-end 2022-12-30

Requires pyspark 3.5.*, pandas, pyarrow, numpy, and statsmodels.
"""

import argparse
import time


# Explicit output schema for a Spark grouped-map Pandas UDF.
RESULT_SCHEMA = """
    variant_id string, run_id string, pair_id string,
    ticker_a string, ticker_b string,
    formation_start date, formation_end date,
    n_obs int, corr double, hedge_ratio double, intercept double,
    coint_pvalue double, half_life double,
    spread_mean double, spread_std double
"""


def estimate_pair(prices):
    """Estimate one pair's log-price cointegration metrics (pandas -> dict).

    Fails closed on unusable input. Spark's caller must group by pair/window.
    An OLS intercept is estimated for reporting; the spread is *unintercepted*
    ln(price_a) - hedge_ratio * ln(price_b), per curated.md.
    """
    import numpy as np
    from statsmodels.tsa.stattools import coint

    ordered = prices.sort_values("trade_date")
    if ordered["trade_date"].duplicated().any():
        raise ValueError("duplicate pair-date rows in formation prices")
    a = ordered["price_a"].to_numpy(dtype=float)
    b = ordered["price_b"].to_numpy(dtype=float)
    if len(a) < 3 or not (np.isfinite(a).all() and np.isfinite(b).all()):
        raise ValueError("insufficient or nonfinite formation prices")
    if (a <= 0).any() or (b <= 0).any():
        raise ValueError("nonpositive formation prices")

    y, x = np.log(a), np.log(b)
    if np.std(x) <= 1e-12 or np.std(y) <= 1e-12:
        raise ValueError("constant log-price series")
    design = np.column_stack((np.ones(len(x)), x))
    intercept, hedge_ratio = np.linalg.lstsq(design, y, rcond=None)[0]
    # Use the same independent/dependent ordering as the hedge-ratio estimate.
    p_value = float(coint(y, x, trend="c", autolag="aic")[1])
    if not np.isfinite(p_value) or not 0 <= p_value <= 1:
        raise ValueError("nonfinite cointegration p-value")

    spread = y - hedge_ratio * x  # approved curated convention (no intercept)
    spread_mean = float(np.mean(spread))
    spread_std = float(np.std(spread, ddof=1))
    if not np.isfinite(spread_std) or spread_std <= 0:
        raise ValueError("constant or invalid spread")

    # AR(1) s_t = alpha + phi*s_(t-1) + eps; hl = -ln(2)/ln(phi).
    phi = float(np.linalg.lstsq(
        np.column_stack((np.ones(len(spread)-1), spread[:-1])),
        spread[1:], rcond=None,
    )[0][1])
    half_life = float(-np.log(2.0) / np.log(phi)) if 0 < phi < 1 else None
    return dict(hedge_ratio=float(hedge_ratio), intercept=float(intercept),
                coint_pvalue=p_value, half_life=half_life,
                spread_mean=spread_mean, spread_std=spread_std)


def run_cointegration(prices, funnel, candidates, *, variant_id,
                       min_observations=250):
    """Return (intermediate updated funnel, accepted pair_stats) Spark frames.

    `funnel` and `candidates` are the outputs from #39; only pairs that
    passed correlation are evaluated. The original funnel rows are retained.
    """
    import pandas as pd
    from pyspark.sql import functions as F, types as T

    if min_observations < 3:
        raise ValueError("min_observations must be >= 3")
    if candidates.filter(F.col("variant_id") != variant_id).limit(1).count():
        raise ValueError("candidates include a different variant")
    if funnel.filter(F.col("variant_id") != variant_id).limit(1).count():
        raise ValueError("funnel includes a different variant")

    candidates = candidates.filter(F.col("reject_reason").isNull())
    # Enforce unique candidate keys and expected intermediate state.
    if candidates.groupBy("variant_id", "pair_id", "formation_end").count().filter("count > 1").limit(1).count():
        raise ValueError("duplicate candidate pair/window keys")
    if candidates.filter(F.col("stage_reached") != "correlated").limit(1).count():
        raise ValueError("candidates must be at correlated stage")

    p = (prices.filter(F.col("variant_id") == variant_id)
         .select("ticker", "trade_date", "adj_close"))
    left = p.alias("a")
    right = p.alias("b")
    c = candidates.alias("c")
    # Preserve metadata from the #39 funnel; join only formation-window prices.
    aligned = (c.join(left, F.col("c.ticker_a") == F.col("a.ticker"), "inner")
               .join(right, (F.col("c.ticker_b") == F.col("b.ticker")) &
                     (F.col("a.trade_date") == F.col("b.trade_date")), "inner")
               .where(F.col("a.trade_date").between(
                   F.col("c.formation_start"), F.col("c.formation_end")))
               .select(*[F.col("c." + name).alias(name) for name in (
                   "variant_id", "run_id", "pair_id", "ticker_a", "ticker_b",
                   "formation_start", "formation_end", "n_obs", "corr")],
                   F.col("a.trade_date").alias("trade_date"),
                   F.col("a.adj_close").alias("price_a"),
                   F.col("b.adj_close").alias("price_b")))

    def apply_estimator(pdf):
        if len(pdf) < min_observations:
            raise ValueError("correlated pair lacks required aligned price history")
        output = estimate_pair(pdf)
        first = pdf.iloc[0]
        metadata = {name: first[name] for name in (
            "variant_id", "run_id", "pair_id", "ticker_a", "ticker_b",
            "formation_start", "formation_end", "n_obs", "corr")}
        return pd.DataFrame([{**metadata, **output}])

    estimates = aligned.groupBy("variant_id", "pair_id", "formation_end").applyInPandas(
        apply_estimator, schema=RESULT_SCHEMA)
    # Preserve the threshold attached to each #39 candidate, not a new default.
    results = estimates.join(
        candidates.select("variant_id", "pair_id", "formation_end", "coint_threshold"),
        ["variant_id", "pair_id", "formation_end"], "inner")
    stats = results.filter(F.col("coint_pvalue") < F.col("coint_threshold"))\
        .drop("coint_threshold")

    decision = results.select(
        "variant_id", "pair_id", "formation_end", "coint_pvalue")
    enriched = (funnel.alias("f")
        .join(decision.alias("d"),
              ["variant_id", "pair_id", "formation_end"], "left")
        .select("f.*", F.col("d.coint_pvalue").alias("test_coint_pvalue")))
    enriched = enriched.withColumn(
        "was_candidate", F.col("reject_reason").isNull())
    enriched = enriched.withColumn(
        "passed_coint", F.col("was_candidate") &
        (F.col("test_coint_pvalue") < F.col("coint_threshold")))
    # A missing result for an accepted screen is a pipeline error, not a pass.
    missing = enriched.filter(
        F.col("was_candidate") & F.col("test_coint_pvalue").isNull()
    ).limit(1).count()
    if missing:
        raise ValueError("cointegration result missing for screened candidate")
    updated = (enriched
        .withColumn("coint_pvalue", F.col("test_coint_pvalue"))
        .withColumn("stage_reached", F.when(F.col("passed_coint"), "cointegrated")
                    .otherwise(F.col("stage_reached")))
        .withColumn("reject_reason", F.when(
                    F.col("was_candidate") & ~F.col("passed_coint"),
                    "coint_pvalue_above_threshold")
                    .otherwise(F.col("reject_reason")))
        .withColumn("reject_detail", F.when(
                    F.col("was_candidate") & ~F.col("passed_coint"),
                    F.concat(F.lit("coint p="), F.col("test_coint_pvalue").cast("string"),
                             F.lit(", required < "),
                             F.col("coint_threshold").cast("string")))
                    .otherwise(F.col("reject_detail")))
        .drop("test_coint_pvalue", "was_candidate", "passed_coint"))
    return updated, stats


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--variant", required=True)
    parser.add_argument("--formation-start", required=True)
    parser.add_argument("--formation-end", required=True)
    parser.add_argument("--min-observations", type=int, default=250)
    parser.add_argument("--prices-root", default="s3a://lake/processed/prices")
    parser.add_argument("--curated-root", default="s3a://lake/curated")
    args = parser.parse_args(argv)
    from spark_jobs.common.spark import get_spark
    spark = get_spark("pairlake-pair-cointegration")
    start = time.perf_counter()
    root = args.curated_root.rstrip("/")
    try:
        price_root = args.prices_root.rstrip("/")
        prices = (spark.read.option("basePath", price_root)
                  .parquet(f"{price_root}/variant_id={args.variant}/"))
        from spark_jobs.common.curated import read_window, write_window
        funnel = read_window(
            spark, root, "pair_funnel_screening", args.variant,
            args.formation_start, args.formation_end)
        candidates = read_window(
            spark, root, "pair_candidates", args.variant,
            args.formation_start, args.formation_end)
        windows = candidates.filter(
            (candidates["formation_start"] != args.formation_start) |
            (candidates["formation_end"] != args.formation_end)).limit(1).count()
        if windows:
            raise ValueError("candidate formation window differs from CLI arguments")
        updated, stats = run_cointegration(
            prices, funnel, candidates, variant_id=args.variant,
            min_observations=args.min_observations)
        updated.cache()
        stats.cache()
        n_pairs = stats.count()
        n_total = updated.count()
        write_window(stats, root, "pair_stats", args.variant,
                     args.formation_start, args.formation_end)
        write_window(updated, root, "pair_funnel_cointegration", args.variant,
                     args.formation_start, args.formation_end)
        print(f"variant={args.variant} pairs={n_pairs} funnel_rows={n_total} "
              f"elapsed_s={time.perf_counter()-start:.2f}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
