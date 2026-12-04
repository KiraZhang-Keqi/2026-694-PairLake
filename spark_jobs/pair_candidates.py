"""#39: Same-sector pair screening and auditable correlation funnel.

Example (Spark configured for MinIO):
  python -m spark_jobs.pair_candidates --variant yf_clean_survivors \
      --formation-start 2019-01-02 --formation-end 2022-12-30 \
      --sector-csv config/universe_milestone.csv --corr-threshold 0.8

The upstream staging prices job (#30) must have produced prices for the variant.
No source rows are altered or silently removed; every same-sector candidate
is represented in pair_funnel, including history/correlation rejects.
"""
import argparse
import csv
import time
import uuid
from pathlib import Path

TICKER_CHANGES_CSV = Path(__file__).resolve().parents[1] / "config" / "ticker_changes.csv"


def ticker_changes(path=TICKER_CHANGES_CSV):
    """(old_ticker, new_ticker) pairs from the ticker-change seed (#34); empty if the file is missing."""
    try:
        with open(path, newline="") as f:
            return [(r["old_ticker"], r["new_ticker"]) for r in csv.DictReader(f)]
    except FileNotFoundError:
        return []


def with_old_tickers(sectors, changes):
    """Give a renamed security's old ticker (FB) the sector of its new ticker (META) when the sector file lacks it.

    A variant without ticker mapping keeps FB rows as their own security; without this they would be left out as
    "not in the sector file" and the FB -> META scenario (#75) would not show its short-history META and phantom FB
    pairs. With mapping on there are no FB prices, so the extra row changes nothing.
    """
    from pyspark.sql import functions as F

    if not changes:
        return sectors
    known = sectors.select("ticker", "sector")
    old = (sectors.sparkSession.createDataFrame(changes, "old_ticker string, ticker string")
           .join(known, "ticker")
           .select(F.col("old_ticker").alias("ticker"), "sector")
           .join(known.select("ticker"), "ticker", "left_anti"))
    return known.unionByName(old)


def screen_pairs(prices, sectors, *, variant_id, run_id, formation_start,
                 formation_end, corr_threshold=0.8, min_observations=250,
                 coint_threshold=0.05, renames=None, unmapped_ticker_policy="strict"):
    """Return (full funnel, correlated candidates) as Spark DataFrames.

    prices: staging prices, with ticker, trade_date, ret_1d, adj_close, variant_id.
    sectors: ticker/sector table. Pair count counts securities with at least one
    observed price in the formation window; missing days are counted by n_obs.
    renames: (old_ticker, new_ticker) pairs, default config/ticker_changes.csv; see with_old_tickers.
    unmapped_ticker_policy: "strict" rejects missing mappings; "permissive" excludes them with a warning.
    """
    from pyspark.sql import functions as F

    if unmapped_ticker_policy not in ("strict", "permissive"):
        raise ValueError("unmapped_ticker_policy must be 'strict' or 'permissive'")

    sectors = with_old_tickers(sectors, ticker_changes() if renames is None else renames)

    if not 0 <= corr_threshold <= 1:
        raise ValueError("corr_threshold must be in [0,1]")
    if min_observations < 2:
        raise ValueError("min_observations must be >= 2")

    prices = (prices.filter(F.col("variant_id") == variant_id)
              .filter(F.col("trade_date").between(formation_start, formation_end))
              .select("ticker", "trade_date", "ret_1d", "adj_close"))
    # Only valid positive prices participate in pair screening. The staging
    # contract guarantees valid adj_close, so an invalid row is an upstream
    # contract violation (block, don't silently drop).
    invalid = prices.filter(F.col("adj_close").isNull() | (F.col("adj_close") <= 0)).limit(1).count()
    if invalid:
        raise ValueError("staging contract violated: null/nonpositive adj_close")
    # Enforce one price observation per ticker and trading date.
    duplicate_prices = (
        prices
        .groupBy("ticker", "trade_date")
        .count()
        .filter(F.col("count") > 1)
        .limit(1)
        .count()
    )

    if duplicate_prices:
        raise ValueError(
            "staging contract violated: duplicate ticker-date observations"
        )

    priced_tickers = prices.select("ticker").distinct()

    invalid_sector_mappings = (
        sectors
        .join(priced_tickers, "ticker", "inner")
        .filter(
            F.col("sector").isNull()
            | (F.trim(F.col("sector")) == "")
        )
        .limit(1)
        .count()
    )

    if invalid_sector_mappings:
        raise ValueError(
            "security master contains null or blank sector mappings "
            "for priced tickers"
        )

    conflicting_sectors = (
        sectors
        .groupBy("ticker")
        .agg(F.countDistinct("sector").alias("sector_count"))
        .filter(F.col("sector_count") > 1)
        .limit(1)
        .count()
    )

    if conflicting_sectors:
        raise ValueError(
            "security master contains conflicting sector mappings"
        )

    securities = (prices.select("ticker").distinct()
                  .join(sectors.select("ticker", "sector").dropDuplicates(["ticker"]),
                        "ticker", "inner"))
    if securities.filter(F.col("sector").isNull()).limit(1).count():
        raise ValueError("null sector in security master")
    unmapped = (priced_tickers
                .join(securities.select("ticker"), "ticker", "left_anti"))
    if unmapped_ticker_policy == "strict":
        missing = unmapped.orderBy("ticker").limit(21).collect()
        if missing:
            tickers = ", ".join(str(row.ticker) for row in missing[:20])
            suffix = ", ..." if len(missing) > 20 else ""
            raise ValueError(f"some priced tickers lack sector mappings: {tickers}{suffix}")
    else:
        n_unmapped = unmapped.count()
        if n_unmapped:
            sample = [r.ticker for r in unmapped.orderBy("ticker").limit(10).collect()]
            print(f"[screen_pairs] WARNING {n_unmapped} priced tickers are not in the sector file "
                  f"and are left out of pair screening, e.g. {sample}", flush=True)
            prices = prices.join(securities.select("ticker"), "ticker", "left_semi")

    a = securities.alias("a")
    b = securities.alias("b")
    pairs = (a.join(b, (F.col("a.sector") == F.col("b.sector")) &
                    (F.col("a.ticker") < F.col("b.ticker")))
             .select(F.col("a.ticker").alias("ticker_a"),
                     F.col("b.ticker").alias("ticker_b"),
                     F.col("a.sector").alias("sector"))
             .withColumn("pair_id", F.concat_ws(":", "ticker_a", "ticker_b")))

    left = prices.alias("a")
    right = prices.alias("b")
    joined = (pairs.alias("p")
              .join(left, F.col("p.ticker_a") == F.col("a.ticker"))
              .join(right, (F.col("p.ticker_b") == F.col("b.ticker")) &
                    (F.col("a.trade_date") == F.col("b.trade_date")))
              .select(F.col("p.pair_id").alias("pair_id"),
                      F.col("a.trade_date").alias("trade_date"),
                      F.col("a.ret_1d").alias("ret_a"),
                      F.col("b.ret_1d").alias("ret_b")))
    # n_obs counts aligned price days; Pearson corr uses only aligned nonnull
    # daily return observations. Spark's corr returns null for degenerate cases.


    stats = (
        joined.groupBy("pair_id")
        .agg(
            F.count("trade_date").cast("int").alias("n_obs"),
            F.sum(
                F.when(
                    F.col("ret_a").isNotNull()
                    & F.col("ret_b").isNotNull(),
                    1
                ).otherwise(0)
            ).cast("int").alias("n_return_obs"),
            F.corr("ret_a", "ret_b").alias("corr"),
        )
    )


    funnel = (
        pairs.join(stats, "pair_id", "left")
        .fillna({"n_obs": 0, "n_return_obs": 0})
        .withColumn("variant_id", F.lit(variant_id))
        .withColumn("run_id", F.lit(run_id))
        .withColumn("formation_start", F.lit(formation_start).cast("date"))
        .withColumn("formation_end", F.lit(formation_end).cast("date"))
        .withColumn("corr_threshold", F.lit(float(corr_threshold)))
        .withColumn("coint_threshold", F.lit(float(coint_threshold)))
        .withColumn(
            "reject_reason",
            F.when(
                (F.col("n_obs") < min_observations)
                | (F.col("n_return_obs") < min_observations),
                "insufficient_history",
            )
            .when(
                F.col("corr").isNull()
                | (F.col("corr") < corr_threshold),
                "corr_below_threshold",
            )
            .otherwise(F.lit(None).cast("string")),
        )
        .withColumn(
            "stage_reached",
            F.when(
                F.col("reject_reason").isNull(),
                "correlated",
            ).otherwise("same_sector"),
        )
        .withColumn(
            "reject_detail",
            F.when(
                F.col("reject_reason") == "insufficient_history",
                F.concat(
                    F.lit("aligned price days="),
                    F.col("n_obs").cast("string"),
                    F.lit(", valid paired returns="),
                    F.col("n_return_obs").cast("string"),
                    F.lit(", required="),
                    F.lit(str(min_observations)),
                ),
            )
            .when(
                F.col("reject_reason") == "corr_below_threshold",
                F.concat(
                    F.lit("corr="),
                    F.coalesce(
                        F.col("corr").cast("string"),
                        F.lit("null"),
                    ),
                    F.lit(", required="),
                    F.lit(str(corr_threshold)),
                ),
            )
            .otherwise(F.lit(None).cast("string")),
        )
    )

    # Do not write accepted funnel rows directly as the final curated table:
    # #40 and #42 must update stage/reject_reason before final publication.
    candidates = funnel.filter(F.col("reject_reason").isNull())
    return funnel, candidates


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--variant", required=True)
    parser.add_argument("--run-id", default=None)
    parser.add_argument("--formation-start", required=True)
    parser.add_argument("--formation-end", required=True)
    parser.add_argument("--corr-threshold", type=float, default=0.8)
    parser.add_argument("--min-observations", type=int, default=250)
    parser.add_argument("--sector-csv", default="config/universe_milestone.csv")
    parser.add_argument("--unmapped-ticker-policy", choices=("strict", "permissive"),
                        default="strict")
    parser.add_argument("--prices-root", default="s3a://lake/processed/prices")
    parser.add_argument("--curated-root", default="s3a://lake/curated")
    args = parser.parse_args(argv)
    from spark_jobs.common.spark import get_spark
    spark = get_spark("pairlake-pair-candidates")
    start = time.perf_counter()
    prices_root = args.prices_root.rstrip("/")
    prices = (
        spark.read
        .option("basePath", prices_root)
        .parquet(f"{prices_root}/variant_id={args.variant}/")
    )
    sectors = spark.read.option("header", True).csv(args.sector_csv)
    run_id = args.run_id or str(uuid.uuid4())
    funnel, candidates = screen_pairs(
        prices, sectors, variant_id=args.variant, run_id=run_id,
        formation_start=args.formation_start, formation_end=args.formation_end,
        corr_threshold=args.corr_threshold, min_observations=args.min_observations,
        unmapped_ticker_policy=args.unmapped_ticker_policy)
    funnel.cache()
    total = funnel.count()
    kept = candidates.count()
    root = args.curated_root.rstrip("/")
    from spark_jobs.common.curated import write_window

    # Temp funnel is intermediate; #40 augments its states before publication.
    write_window(funnel, root, "pair_funnel_screening", args.variant,
                 args.formation_start, args.formation_end)
    write_window(candidates, root, "pair_candidates", args.variant,
                 args.formation_start, args.formation_end)
    print(f"variant={args.variant} run_id={run_id} same_sector={total} "
          f"correlated={kept} rejected={total-kept} elapsed_s={time.perf_counter()-start:.2f}")
    spark.stop()


if __name__ == "__main__":
    main()
