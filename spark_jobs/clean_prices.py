"""#29: raw prices -> processed/prices_clean/ (types, latest ingestion, dedup, hard checks + quarantine).

    spark-submit spark_jobs/clean_prices.py --variant yf_clean_pit --start 2022-01-01 --end 2024-12-31
    spark-submit spark_jobs/clean_prices.py --variant yf_clean_pit --date 2024-06-10

Reads s3a://lake/raw/prices/source=<variant source>/ (every ingestion), and per (ticker, trade_date) keeps the row
of the latest `ingested_at` (raw is append-only; yfinance rewrites history after splits). Then, in order
(docs/contracts/staging.md, "Checks at this layer"):

  schema_matches                                      critical  block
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
from dq.runner import apply_checks, print_summary, staging_quarantine
from spark_jobs.common.job import LAKE, parser, run, write_partitions

RAW_TYPES = {"ticker": "string", "trade_date": "date", "open": "double", "high": "double", "low": "double",
             "close": "double", "volume": "bigint", "source": "string", "ingested_at": "timestamp"}
OUT_COLS = ["ticker", "trade_date", "open", "high", "low", "close", "volume", "source", "ingested_at",
            "variant_id", "run_id"]


def main(argv=None):
    args = parser(__doc__.splitlines()[0]).parse_args(argv)

    def body(spark, variant, run_id, start, end):
        vid, source = variant["variant_id"], variant["source"]
        raw = (spark.read.option("basePath", f"{LAKE}/raw/prices/").parquet(f"{LAKE}/raw/prices/source={source}/")
               .where(F.col("trade_date").between(start, end)))
        rows_in = raw.count()
        typed = raw.select(*[F.col(c).cast(t).alias(c) for c, t in RAW_TYPES.items()])

        # latest ingestion per key; superseded rows are kept history in raw, not errors
        w = Window.partitionBy("ticker", "trade_date")
        latest = (typed.withColumn("_max", F.max("ingested_at").over(w))
                  .where(F.col("ingested_at") == F.col("_max")).drop("_max").cache())
        superseded = rows_in - latest.count()

        checks = [
            SchemaMatches(RAW_TYPES, severity="critical", action="block"),
            UniqueKey(["ticker", "trade_date"], order_by="ingested_at", severity="major", action="fix"),
            NotNull(["ticker", "trade_date", "open", "high", "low", "close", "volume"], severity="critical",
                    action="quarantine"),
            PositivePrice(severity="critical", action="quarantine"),
        ]
        # schema is checked on the raw columns; the dq_* / partition columns are added after
        out, summary = apply_checks(latest, checks[:2], run_id=run_id, dataset_id="staging.prices_clean",
                                    variant_id=vid)
        staged = (out.withColumn("variant_id", F.lit(vid)).withColumn("run_id", F.lit(run_id))
                  .withColumn("dt", F.col("trade_date").cast("string")))
        out, summary2 = apply_checks(staged, checks[2:], run_id=run_id, dataset_id="staging.prices_clean",
                                     variant_id=vid, quarantine=staging_quarantine(vid))
        summary["results"] += summary2["results"]
        summary["rows_quarantined"] = summary2["rows_quarantined"]
        print_summary(summary)

        out = out.select(*OUT_COLS, "dt").cache()
        rows_out = out.count()
        write_partitions(out, f"{LAKE}/processed/prices_clean/variant_id={vid}/")
        print(f"  superseded by a later ingestion: {superseded}")
        return rows_in, rows_out, summary["rows_quarantined"]

    return run("clean_prices", args, body)


if __name__ == "__main__":
    sys.exit(main())
