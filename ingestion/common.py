"""Shared helpers for the raw-layer ingestion jobs (#26, #27, #28).

Every job:
  * takes `--run-id` (Airflow passes `<dag_id>.<task_id>.<ds>.<try>`) or builds a manual one,
  * writes Parquet to s3://lake/raw/... with an explicit Arrow schema (types from docs/contracts/raw.md),
  * logs one meta.pipeline_runs row through dq/meta_log.py.
"""
import argparse
import datetime as dt
import logging
import os
import time
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import s3fs

from dq import meta_log

BUCKET = "lake"
ROOT = Path(__file__).resolve().parents[1]
DEV_UNIVERSE = ROOT / "config" / "universe_dev.csv"

log = logging.getLogger("ingestion")
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")


def s3():
    return s3fs.S3FileSystem(
        key=os.environ["MINIO_ROOT_USER"],
        secret=os.environ["MINIO_ROOT_PASSWORD"],
        client_kwargs={"endpoint_url": os.getenv("MINIO_ENDPOINT", "http://minio:9000")},
    )


def utc_now():
    return pd.Timestamp.now(tz="UTC").floor("us")


def read_tickers(path=DEV_UNIVERSE, tickers=None):
    """Tickers from a CSV with a `ticker` column (or one ticker per line), or an explicit comma list."""
    if tickers:
        return [t.strip().upper() for t in tickers.split(",") if t.strip()]
    df = pd.read_csv(path, dtype=str, keep_default_na=False)  # "NA" (Nano Labs) is a ticker, not a missing value
    col = "ticker" if "ticker" in df.columns else df.columns[0]
    tickers = df[col].str.strip().str.upper()
    return tickers[tickers != ""].drop_duplicates().tolist()


def batches(items, size):
    return [items[i:i + size] for i in range(0, len(items), size)]


def with_retry(fn, *args, tries=3, base_delay=2.0, what="call", **kwargs):
    """Call fn with exponential backoff (2 s, 4 s, ...); re-raises after the last try."""
    for attempt in range(1, tries + 1):
        try:
            return fn(*args, **kwargs)
        except Exception as e:  # network / rate limit / parse errors all retry the same way
            if attempt == tries:
                raise
            delay = base_delay * 2 ** (attempt - 1)
            log.warning("%s failed (try %d/%d): %s; retrying in %.0fs", what, attempt, tries, e, delay)
            time.sleep(delay)


def write_parquet(df, key, schema, fs=None):
    """Write df (columns in schema order) to s3://lake/<key> as snappy Parquet; returns the s3 path."""
    fs = fs or s3()
    table = pa.Table.from_pandas(df[schema.names], schema=schema, preserve_index=False)
    path = f"{BUCKET}/{key}"
    with fs.open(path, "wb") as f:
        pq.write_table(table, f, compression="snappy")
    return f"s3://{path}"


def base_parser(description):
    p = argparse.ArgumentParser(description=description)
    p.add_argument("--run-id", help="Airflow run id <dag_id>.<task_id>.<ds>.<try>; default: manual.<task>.<dt>.<n>")
    p.add_argument("--dt", help="ingestion date partition YYYY-MM-DD (default: logical date of --run-id, else today UTC)")
    return p


def ingestion_date(args):
    if args.dt:
        return dt.date.fromisoformat(args.dt)
    if args.run_id:
        return meta_log.parse_run_id(args.run_id)[2]
    return dt.datetime.now(dt.timezone.utc).date()
