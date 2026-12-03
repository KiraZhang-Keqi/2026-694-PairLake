"""Isolated DQ probes on available market data; this is not a full DAG run."""

import datetime as dt
import hashlib
import json
import os
import uuid
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq
import psycopg2
from psycopg2 import sql

from dq import inject, meta_log, variants
from dq.checks import PriceJump
from dq.runner import apply_checks
from ingestion.common import s3
from spark_jobs.adjust_prices import fill_gaps
from spark_jobs.common.gaps import find_gaps
from spark_jobs.common.spark import get_spark
from spark_jobs.trading_calendar import log_gaps


def create_metadata_database(name):
    """Create a dedicated database so scenario variants never enter shared metadata."""
    if meta_log._conn is not None and not meta_log._conn.closed:
        raise RuntimeError("Cannot isolate metadata while a meta_log connection is already open")
    connection = psycopg2.connect(
        host=os.getenv("META_DB_HOST", "postgres"),
        port=int(os.getenv("META_DB_PORT", "5432")),
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
    )
    connection.autocommit = True
    try:
        with connection.cursor() as cursor:
            cursor.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
    finally:
        connection.close()

    os.environ["POSTGRES_DB"] = name
    with meta_log.connect().cursor() as cursor:
        cursor.execute("SELECT current_database()")
        if cursor.fetchone()[0] != name:
            raise RuntimeError("Metadata connection is not using the scenario database")
        ddl = Path(meta_log.__file__).resolve().parents[1] / "warehouse" / "meta_ddl.sql"
        cursor.execute(ddl.read_text(encoding="utf-8"))
    meta_log.register_datasets()


def main():
    tag = "issue74_" + uuid.uuid4().hex[:12]
    root = f"lake/tmp/{tag}"
    fs = s3()
    files = sorted(fs.glob("lake/raw/prices/source=yfinance/dt=2024-05-*/*.parquet"))
    if not files:
        raise RuntimeError("No May 2024 yfinance inputs found")
    frames = [pq.read_table(path, filesystem=fs).to_pandas() for path in files]
    clean = pd.concat(frames, ignore_index=True)
    clean = clean[clean.ticker == "AAPL"].sort_values("trade_date").reset_index(drop=True)
    if clean.trade_date.duplicated().any():
        raise RuntimeError("Input contains duplicate ticker dates")
    injected = clean
    for day in ("2024-05-08", "2024-05-22"):
        injected, _ = inject.apply_scenario(injected, "dropped_day", "AAPL", dt.date.fromisoformat(day))
    injected, _ = inject.apply_scenario(injected, "price_x100", "AAPL", dt.date(2024, 5, 14))
    for name, frame in (("clean", clean), ("injected", injected)):
        with fs.open(f"{root}/{name}.parquet", "wb") as file:
            frame.to_parquet(file, index=False)
    print(f"scenario_root=s3://{root}", flush=True)
    create_metadata_database(tag)
    print(f"metadata_database={tag}", flush=True)

    template = variants.get_variant("yf_raw_survivors")
    vids = {name: f"{tag}_{name}" for name in ("clean", "unchecked", "checked")}
    entries = {}
    for name, vid in vids.items():
        entry = {key: template[key] for key in (*variants.FIELDS, "config_hash")}
        entry["description"] = f"Issue 74 isolated DQ probe: {name}"
        if name == "checked":
            entry["dq_exclusions"] = True
            entry["gap_policy"] = "ffill_1"
        entry["config_hash"] = hashlib.sha256(
            json.dumps({key: entry[key] for key in variants.FIELDS}, sort_keys=True).encode()
        ).hexdigest()[:16]
        entries[vid] = entry
    # These are probe identifiers, not registered pipeline configuration.
    variants.upsert(entries)

    for name, frame in (("clean", clean), ("checked", injected)):
        vid = vids[name]
        run = meta_log.log_run_start("price_jump_probe", variant_id=vid)
        try:
            prices = frame.copy().reset_index(drop=True)
            prices["ret_1d"] = prices.adj_close.pct_change(fill_method=None)
            action = "quarantine" if name == "checked" else "warn"
            out, summary = apply_checks(
                prices, [PriceJump(0.4, severity="major", action=action)],
                run_id=run, dataset_id="staging.prices", variant_id=vid,
                quarantine=lambda check: f"s3://{root}/quarantine/{check.name}",
            )
            with fs.open(f"{root}/{name}_after_price_check.parquet", "wb") as file:
                out.to_parquet(file, index=False)
            meta_log.log_run_end(run, len(prices), len(out), summary["rows_quarantined"])
            print(f"{name}: price_check_run={run} results={summary['results']}", flush=True)
        except Exception as exc:
            meta_log.log_run_end(run, status="failed", error=repr(exc))
            raise

    spark = get_spark(tag)
    spark.sparkContext.setLogLevel("ERROR")
    try:
        for name, vid in (("unchecked", vids["unchecked"]), ("checked", vids["checked"])):
            run = meta_log.log_run_start("gap_probe", variant_id=vid)
            try:
                path = "injected.parquet" if name == "unchecked" else "checked_after_price_check.parquet"
                prices = spark.read.parquet(f"s3a://{root}/{path}")
                calendar = spark.read.parquet("s3a://lake/processed/calendar/")
                gaps, counts = find_gaps(prices, calendar)
                result = log_gaps(gaps, counts, run, vid, "staging.prices", 0.05)
                meta_log.log_run_end(run, prices.count(), prices.count(), 0)
                print(f"{name}: gap_probe_run={run} totals={result}", flush=True)
            except Exception as exc:
                meta_log.log_run_end(run, status="failed", error=repr(exc))
                raise
            if name == "checked":
                fill_run = meta_log.log_run_start("fill_probe", variant_id=vid)
                try:
                    filled, n_filled = fill_gaps(prices, calendar, 1)
                    filled.write.mode("errorifexists").parquet(f"s3a://{root}/filled")
                    gaps, counts = find_gaps(filled, calendar)
                    fill_result = log_gaps(gaps, counts, fill_run, vid, "staging.prices", 0.05)
                    meta_log.log_run_end(fill_run, prices.count(), filled.count(), 0)
                    print(f"fill_probe_run={fill_run} filled={n_filled} totals={fill_result}", flush=True)
                except Exception as exc:
                    meta_log.log_run_end(fill_run, status="failed", error=repr(exc))
                    raise
    finally:
        spark.stop()
    print(f"variants={vids}", flush=True)


if __name__ == "__main__":
    main()
