"""#42 (consolidated #68): run PairLake gold pairs for registered variants.

Example after staging + registry are available:
 python -m spark_jobs.pair_variants \\
    --formation-start 2019-01-02 --formation-end 2022-12-30 \\
    --test-start 2023-01-03 --test-end 2023-12-29

Requires PySpark, pandas, pyarrow, statsmodels, and PyYAML.
No upstream staging jobs are run here. Their price partitions must already exist.
"""
import argparse
import datetime as dt
import hashlib
import uuid
from pathlib import Path


def registered_variants(config_path):
    """Read IDs from the team's source x profile x universe registry YAML."""
    import yaml
    path = Path(config_path)
    if not path.exists():
        raise FileNotFoundError(
            f"Missing {path}; obtain the approved registry from #25/#67 before executing variants")
    data = yaml.safe_load(path.read_text(encoding="utf-8"))
    if not isinstance(data, dict) or not isinstance(data.get("variants"), dict):
        raise ValueError("variant registry must contain a variants mapping")
    variants = data["variants"]
    if not variants:
        raise ValueError("variant registry contains no variants")
    for key, details in variants.items():
        if not isinstance(key, str) or not key or not isinstance(details, dict):
            raise ValueError("malformed registered variant")
        if not all(details.get(field) for field in ("source", "cleaning_profile", "universe_mode")):
            raise ValueError(f"variant {key} missing source/profile/universe")
    return list(variants)


def validate_windows(formation_start, formation_end, test_start, test_end):
    fs, fe, ts, te = (dt.date.fromisoformat(v) for v in
                      (formation_start, formation_end, test_start, test_end))
    if not (fs <= fe < ts <= te):
        raise ValueError("need formation_start <= formation_end < test_start <= test_end")


def _materialize(df):
    """Compute df once and cut its lineage.

    Every stage validates its inputs with small Spark actions (`limit(1).count()`). Without this, each of those
    actions recomputes all earlier stages, including the per-pair statsmodels fits; on the 191-ticker dev universe
    one variant ran ~900 Spark jobs and was killed at 5 GB. A local checkpoint keeps the rows (memory and disk).
    """
    return df.localCheckpoint(eager=True)


def run_variant(prices, sectors, *, variant_id, run_id, formation_start,
                formation_end, test_start, test_end, corr_threshold=0.8,
                min_observations=250, coint_threshold=0.05):
    """Return final funnel, stats, full-grid signals, backtests for one variant.

    Empty stages are handled by explicit schemas rather than assuming some
    pairs always pass correlation or cointegration.
    """
    from pyspark.sql import functions as F
    from spark_jobs.pair_candidates import screen_pairs
    from spark_jobs.pair_cointegration import run_cointegration, RESULT_SCHEMA
    from spark_jobs.pair_signals import run_signals, SIGNALS_SCHEMA
    from spark_jobs.pair_backtest import run_backtest, PARAM_GRID, BACKTEST_SCHEMA
    from spark_jobs.pair_variant_compare import finalize_funnel

    validate_windows(formation_start, formation_end, test_start, test_end)
    spark = prices.sparkSession
    prices = _materialize(prices)
    sectors = _materialize(sectors)
    funnel, candidates = screen_pairs(
        prices, sectors, variant_id=variant_id, run_id=run_id,
        formation_start=formation_start, formation_end=formation_end,
        corr_threshold=corr_threshold, min_observations=min_observations,
        coint_threshold=coint_threshold)
    funnel = _materialize(funnel)
    candidates = _materialize(candidates)
    if candidates.limit(1).count():
        updated, stats = run_cointegration(prices, funnel, candidates,
                                           variant_id=variant_id,
                                           min_observations=min_observations)
    else:
        updated = (funnel.withColumn("coint_pvalue", F.lit(None).cast("double")))
        stats = spark.createDataFrame([], RESULT_SCHEMA)
    stats = _materialize(stats)
    updated = _materialize(updated)
    if stats.limit(1).count():
        signals = run_signals(prices, stats, variant_id=variant_id,
                              test_start=test_start, test_end=test_end,
                              params=PARAM_GRID)
        signals = _materialize(signals)
        backtests = run_backtest(signals, stats, variant_id=variant_id,
                                 test_start=test_start, test_end=test_end,
                                 params=PARAM_GRID)
    else:
        signals = spark.createDataFrame([], SIGNALS_SCHEMA)
        backtests = spark.createDataFrame([], BACKTEST_SCHEMA)
    backtests = _materialize(backtests)
    final = _materialize(finalize_funnel(updated, signals, backtests))
    return final, stats, signals, backtests


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--variants-config", default="config/variants.yml")
    p.add_argument("--variant", action="append", default=None,
                   help="Optional registered variant to run; repeat for a subset")
    p.add_argument("--formation-start", required=True)
    p.add_argument("--formation-end", required=True)
    p.add_argument("--test-start", required=True)
    p.add_argument("--test-end", required=True)
    p.add_argument("--corr-threshold", type=float, default=0.8)
    p.add_argument("--coint-threshold", type=float, default=0.05)
    p.add_argument("--min-observations", type=int, default=250)
    p.add_argument("--sector-csv", default="config/universe_dev.csv")
    p.add_argument("--prices-root", default="s3a://lake/processed/prices")
    p.add_argument("--curated-root", default="s3a://lake/curated")
    p.add_argument("--comparison-output")
    p.add_argument("--flips-output")
    p.add_argument("--run-id", default=None)
    args = p.parse_args(argv)
    validate_windows(args.formation_start, args.formation_end, args.test_start, args.test_end)
    registry = registered_variants(args.variants_config)
    variants = args.variant or registry
    if len(set(variants)) != len(variants) or any(v not in registry for v in variants):
        p.error("--variant must name distinct registered variants")

    from spark_jobs.common.spark import get_spark
    from spark_jobs.common.curated import read_window, write_window
    from spark_jobs.pair_variant_compare import compare_variants
    from pyspark.sql import functions as F
    spark = get_spark("pairlake-variant-comparison")
    try:
        sectors = spark.read.option("header", True).csv(args.sector_csv)
        frames = []
        from functools import reduce
        root = args.curated_root.rstrip("/")
        for variant in variants:
            path = f"{args.prices_root.rstrip('/')}/variant_id={variant}/"
            try:
                prices = (spark.read.option("basePath", args.prices_root.rstrip('/'))
                          .parquet(path))
            except Exception as exc:
                raise RuntimeError(f"staging prices unavailable for registered variant={variant}: {path}") from exc
            run_id = args.run_id or str(uuid.uuid4())
            final, stats, signals, backtests = run_variant(
                prices, sectors, variant_id=variant, run_id=run_id,
                formation_start=args.formation_start,
                formation_end=args.formation_end,
                test_start=args.test_start, test_end=args.test_end,
                corr_threshold=args.corr_threshold,
                min_observations=args.min_observations,
                coint_threshold=args.coint_threshold)
            # Materialize backtest first: later writes can otherwise trigger
            # recomputation of expensive grouped-map transformations.
            for label, df in (("pair_funnel", final), ("pair_stats", stats),
                              ("signals", signals), ("backtest", backtests)):
                start, end = ((args.formation_start, args.formation_end)
                              if label in ("pair_funnel", "pair_stats")
                              else (args.test_start, args.test_end))
                write_window(
                    df, root, label, variant, start, end,
                    suffix="grid" if label in ("signals", "backtest") else None)
            frames.append(variant)
            print(f"variant={variant} finished gold pair outputs")

        # Re-read persisted outputs, not unmaterialized Spark lineages.
        funnel_frames = []
        backtest_frames = []
        for variant in frames:
            funnel_frames.append(read_window(
                spark, root, "pair_funnel", variant,
                args.formation_start, args.formation_end))
            backtest_frames.append(read_window(
                spark, root, "backtest", variant,
                args.test_start, args.test_end, suffix="grid"))
        funnels = reduce(lambda a, b: a.unionByName(b), funnel_frames)
        backtests = reduce(lambda a, b: a.unionByName(b), backtest_frames)
        comparison = compare_variants(funnels, backtests, variants)
        flips = comparison.filter(F.col("verdict_changed"))
        variant_set = hashlib.sha256("\n".join(sorted(variants)).encode()).hexdigest()[:12]
        comparison_dir = (Path("experiments") / "variants"
                          / f"formation={args.formation_start}_{args.formation_end}"
                          / f"test={args.test_start}_{args.test_end}"
                          / f"variant_set={variant_set}")
        comparison.write.mode("overwrite").parquet(
            args.comparison_output or str(comparison_dir / "compare.parquet"))
        flips.write.mode("overwrite").parquet(
            args.flips_output or str(comparison_dir / "verdict_flips.parquet"))
        print(f"variants={len(variants)} comparisons={comparison.count()} "
              f"verdict_flip_rows={flips.count()}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
