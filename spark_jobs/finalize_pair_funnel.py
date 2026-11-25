"""Publish the final curated pair funnel from screening and daily backtest outputs."""
import argparse
import datetime as dt


def validate_windows(formation_start, formation_end, test_start, test_end):
    fs, fe, ts, te = (
        dt.date.fromisoformat(value)
        for value in (formation_start, formation_end, test_start, test_end)
    )
    if not (fs <= fe < ts <= te):
        raise ValueError("need formation_start <= formation_end < test_start <= test_end")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--variant", required=True)
    parser.add_argument("--formation-start", required=True)
    parser.add_argument("--formation-end", required=True)
    parser.add_argument("--test-start", required=True)
    parser.add_argument("--test-end", required=True)
    parser.add_argument("--curated-root", default="s3a://lake/curated")
    args = parser.parse_args(argv)
    validate_windows(
        args.formation_start, args.formation_end, args.test_start, args.test_end
    )

    from spark_jobs.common.curated import read_window, write_window
    from spark_jobs.common.spark import get_spark
    from spark_jobs.pair_variant_compare import finalize_funnel

    spark = get_spark("pairlake-finalize-pair-funnel")
    try:
        root = args.curated_root.rstrip("/")
        funnel = read_window(
            spark,
            root,
            "pair_funnel_cointegration",
            args.variant,
            args.formation_start,
            args.formation_end,
        )
        signals = read_window(
            spark, root, "signals", args.variant, args.test_start, args.test_end, suffix="grid"
        )
        backtests = read_window(
            spark, root, "backtest", args.variant, args.test_start, args.test_end, suffix="grid"
        )
        final = finalize_funnel(funnel, signals, backtests)
        path = write_window(
            final, root, "pair_funnel", args.variant, args.formation_start, args.formation_end
        )
        print(f"variant={args.variant} final_funnel_rows={final.count()} output={path}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
