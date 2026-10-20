"""#25: the same checks on pandas and Spark give the same answer, and quarantine writes to MinIO.

    docker compose -f infra/docker-compose.yml exec -T airflow-scheduler python -m dq.selftest

Uses 6 hand-made rows (null trade_date, negative close, a duplicate key, a -90 % jump) and writes the
quarantined rows to clearly labelled test paths:
    s3://lake/quarantine/raw/prices/source=dq_selftest/dt=<today>/not_null/            (pandas)
    s3://lake/quarantine/staging/variant_id=dq_selftest/check=positive_price/dt=.../   (Spark)
"""
import datetime as dt

import pandas as pd

from dq import meta_log
from dq.checks import NotNull, PositivePrice, PriceJump, RowCountGt, SchemaMatches, UniqueKey, ValueBetween
from dq.runner import apply_checks, print_summary, raw_quarantine, staging_quarantine

D = dt.date
ROWS = [  # ticker, trade_date, close, volume, ret_1d, ingested_at
    ("NVDA", D(2024, 6, 7), 1208.88, 412386000, 0.01, 1),
    ("NVDA", D(2024, 6, 10), 121.79, 313434100, -0.899, 1),   # unadjusted split day
    ("AAPL", D(2024, 6, 10), 193.12, 97262100, 0.0, 1),
    ("AAPL", D(2024, 6, 10), 193.12, 97262100, 0.0, 2),       # duplicate key, later ingestion
    ("AMD", None, 160.0, 1000, 0.0, 1),                       # null trade_date
    ("INTC", D(2024, 6, 11), -1.0, 1000, 0.0, 1),             # negative price
]


def frame():
    df = pd.DataFrame(ROWS, columns=["ticker", "trade_date", "close", "volume", "ret_1d", "ingested_at"])
    for c in ("open", "high", "low"):
        df[c] = df["close"]
    df["dt"] = df["trade_date"].astype(str)
    return df


def checks():
    return [
        SchemaMatches({"ticker": "string", "trade_date": "date", "close": "double", "volume": "bigint",
                       "ret_1d": "double", "ingested_at": "bigint", "open": "double", "high": "double",
                       "low": "double", "dt": "string"}, severity="critical", action="warn"),
        RowCountGt(0, severity="major", action="block"),
        UniqueKey(["ticker", "trade_date"], order_by="ingested_at", severity="major", action="fix"),
        NotNull(["ticker", "trade_date", "close"], severity="critical", action="quarantine"),
        PositivePrice(severity="critical", action="quarantine"),
        ValueBetween("volume", low=0, severity="minor", action="warn"),
        PriceJump(0.4, severity="major", action="warn"),
    ]


def main():
    meta_log.register_datasets()
    today = dt.datetime.now(dt.timezone.utc).date()

    run_p = meta_log.log_run_start("dq_selftest_pandas")
    out_p, sum_p = apply_checks(frame(), checks()[1:], run_id=run_p, dataset_id="raw.prices.yfinance",
                                quarantine=raw_quarantine("prices", "dq_selftest", today))
    meta_log.log_run_end(run_p, rows_in=sum_p["rows_in"], rows_out=len(out_p), rows_quarantined=sum_p["rows_quarantined"])
    print("pandas:")
    print_summary(sum_p)

    from spark_jobs.common.spark import get_spark
    spark = get_spark("dq_selftest")
    sdf = spark.createDataFrame(frame(), "ticker string, trade_date date, close double, volume bigint, ret_1d double, "
                                         "ingested_at bigint, open double, high double, low double, dt string")
    run_s = meta_log.log_run_start("dq_selftest_spark")
    out_s, sum_s = apply_checks(sdf, checks(), run_id=run_s, dataset_id="staging.prices",
                                quarantine=staging_quarantine("dq_selftest"))
    meta_log.log_run_end(run_s, rows_in=sum_s["rows_in"], rows_out=out_s.count(),
                         rows_quarantined=sum_s["rows_quarantined"])
    print("spark:")
    print_summary(sum_s)

    same = [(a["check"], a["passed"], a["rows_failed"]) for a in sum_p["results"]] == \
           [(b["check"], b["passed"], b["rows_failed"]) for b in sum_s["results"][1:]]
    q = spark.read.parquet("s3a://lake/quarantine/staging/variant_id=dq_selftest/check=positive_price/")
    print("spark quarantine rows:", q.select("ticker", "trade_date", "dq_check", "dq_reason", "dq_result_id").collect())
    assert same, "pandas and Spark disagree"
    assert len(out_p) == out_s.count() == 3, (len(out_p), out_s.count())
    print(f"selftest OK: pandas == spark, rows out {len(out_p)}, run ids {run_p}, {run_s}")
    spark.stop()


if __name__ == "__main__":
    main()
