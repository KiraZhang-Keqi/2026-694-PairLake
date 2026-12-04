"""#29: raw prices -> processed/prices_clean/ (types, latest ingestion, dedup, hard checks + quarantine).

    spark-submit spark_jobs/clean_prices.py --variant yf_clean_pit --start 2022-01-01 --end 2024-12-31
    spark-submit spark_jobs/clean_prices.py --variant yf_clean_pit --date 2024-06-10

Reads s3a://lake/raw/prices/source=<variant source>/ (every ingestion), and per (ticker, trade_date) keeps the row
of the latest `ingested_at` (raw is append-only; yfinance rewrites history after splits). Checks, in order
(docs/contracts/staging.md, "Checks at this layer"):

  schema_matches (raw columns, before any cast)       critical  block
  not_null_key(ticker, trade_date, ingested_at)       critical  quarantine (before the latest ingestion is picked;
                                                      a row without a trade_date belongs to no window, so every run
                                                      reports it, under dt=__HIVE_DEFAULT_PARTITION__)
  unique_key(ticker, trade_date)                      major     fix (exact duplicates inside one ingestion)
  not_null(ticker, trade_date, open..close, volume)   critical  quarantine
  positive_price(open, high, low, close)              critical  quarantine

Output (internal hand-off to adjust_prices.py, still on the source's price basis):
    s3a://lake/processed/prices_clean/variant_id=<id>/dt=<trade_date>/
Quarantine: s3a://lake/quarantine/staging/variant_id=<id>/check=<check>/dt=<trade_date>/
"""
import sys

from pyspark.sql import Window, functions as F

from dq.checks import NotNull, PositivePrice, SchemaMatches, UniqueKey
from dq.runner import apply_checks, empty_summary, print_summary, staging_quarantine
from spark_jobs.common.job import LAKE, is_isolated_lake, parser, run, write_partitions

RAW_TYPES = {"ticker": "string", "trade_date": "date", "open": "double", "high": "double", "low": "double",
             "close": "double", "volume": "bigint", "source": "string", "ingested_at": "timestamp"}
OUT_COLS = ["ticker", "trade_date", "open", "high", "low", "close", "volume", "source", "ingested_at",
            "variant_id", "run_id"]


def main(argv=None):
    p = parser(__doc__.splitlines()[0])
    p.add_argument("--disable-dq", action="store_true", help="skip DQ checks for an isolated experiment")
    args = p.parse_args(argv)
    if args.disable_dq and not is_isolated_lake(LAKE):
        p.error("--disable-dq requires a PAIRLAKE_LAKE_ROOT under s3a://lake/tmp/")

    def body(spark, variant, run_id, start, end):
        vid, source = variant["variant_id"], variant["source"]
        log = dict(run_id=run_id, dataset_id="staging.prices_clean", variant_id=vid, window=(start, end))
        q = staging_quarantine(vid)
        raw = spark.read.option("basePath", f"{LAKE}/raw/prices/").parquet(f"{LAKE}/raw/prices/source={source}/")
        if args.disable_dq:
            summary = empty_summary()
        else:
            raw, summary = apply_checks(raw, [SchemaMatches(RAW_TYPES, allow_extra=True, severity="critical",
                                                            action="block")], **log)
        typed = (raw.where(F.col("trade_date").between(start, end) | F.col("trade_date").isNull())
                 .select(*[F.col(c).cast(t).alias(c) for c, t in RAW_TYPES.items()])
                 .withColumn("variant_id", F.lit(vid)).withColumn("run_id", F.lit(run_id))
                 .withColumn("dt", F.col("trade_date").cast("string")).cache())
        rows_in = typed.count()

        # rows without a key cannot take part in "latest ingestion per key": quarantine them first
        if args.disable_dq:
            s_key = empty_summary()
        else:
            typed, s_key = apply_checks(typed, [NotNull(["ticker", "trade_date", "ingested_at"], name="not_null_key",
                                                        severity="critical", action="quarantine")],
                                        key_cols=("ticker", "trade_date", "ingested_at"), quarantine=q, **log)

        # latest ingestion per key; superseded rows are kept history in raw, not errors
        w = Window.partitionBy("ticker", "trade_date")
        latest = (typed.withColumn("_max", F.max("ingested_at").over(w))
                  .where(F.col("ingested_at") == F.col("_max")).drop("_max").cache())
        superseded = rows_in - s_key["rows_quarantined"] - latest.count()

        checks = [
            UniqueKey(["ticker", "trade_date"], order_by="ingested_at", severity="major", action="fix"),
            NotNull(["ticker", "trade_date", "open", "high", "low", "close", "volume"], severity="critical",
                    action="quarantine"),
            PositivePrice(severity="critical", action="quarantine"),
        ]
        if args.disable_dq:
            out = latest
            s_rows = empty_summary()
        else:
            out, s_rows = apply_checks(latest, checks, quarantine=q, **log)
        summary["rows_in"] = rows_in
        for s in (s_key, s_rows):
            summary["results"] += s["results"]
            summary["rows_quarantined"] += s["rows_quarantined"]
            summary["rows_fixed"] += s["rows_fixed"]
        print_summary(summary)

        out = out.select(*OUT_COLS, "dt").cache()
        rows_out = out.count()
        # nothing read (e.g. raw not ingested yet) is no evidence that older output is wrong: keep it
        write_partitions(out, f"{LAKE}/processed/prices_clean/variant_id={vid}/",
                         window=(start, end) if rows_in else None)
        print(f"  superseded by a later ingestion: {superseded}")
        return rows_in, rows_out, summary["rows_quarantined"]

    return run("clean_prices", args, body)


if __name__ == "__main__":
    sys.exit(main())
