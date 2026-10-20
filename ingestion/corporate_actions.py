"""#28: splits and dividends per ticker -> s3://lake/raw/corporate_actions/source=yfinance/dt=<ingestion date>/

    python -m ingestion.corporate_actions --tickers-file config/universe_dev.csv
    python -m ingestion.corporate_actions --tickers NVDA,AAPL,TSLA

Pulls the **whole history** of each ticker (not only the price window): yfinance's close is adjusted for
every split up to the download day, so staging needs later splits too (docs/contracts/raw.md).

Exit codes: 0 ok, 1 error (run logged as failed), 2 a split spot check failed (run logged as blocked).
"""
import datetime as dt
import sys
import time

import pandas as pd
import pyarrow as pa
import yfinance as yf

from dq import meta_log
from ingestion.common import (DEV_UNIVERSE, base_parser, batches, ingestion_date, log, read_tickers, s3,
                              utc_now, with_retry, write_parquet)

SOURCE = "yfinance"
DATASET_ID = "raw.corporate_actions.yfinance"
SCHEMA = pa.schema([
    ("ticker", pa.string()),
    ("ex_date", pa.date32()),
    ("action_type", pa.string()),
    ("value", pa.float64()),
    ("source", pa.string()),
    ("ingested_at", pa.timestamp("us", tz="UTC")),
])
# (ticker, ex_date, ratio) that must be present when the ticker is ingested (#28 DoD)
SPOT_CHECKS = [("NVDA", dt.date(2024, 6, 10), 10.0), ("AAPL", dt.date(2020, 8, 31), 4.0),
               ("TSLA", dt.date(2022, 8, 25), 3.0)]


def fetch_actions(ticker):
    """Long-format actions of one ticker: split ratio new/old, dividend cash per share."""
    a = yf.Ticker(ticker).actions
    if a is None or a.empty:
        return pd.DataFrame(columns=["ticker", "ex_date", "action_type", "value"])
    a = a.reset_index()
    a["ex_date"] = pd.to_datetime(a.iloc[:, 0]).dt.date  # exchange-local date of the tz-aware index
    parts = []
    for col, kind in (("Stock Splits", "split"), ("Dividends", "dividend")):
        if col in a.columns:
            sel = a.loc[a[col] != 0, ["ex_date", col]].rename(columns={col: "value"})
            sel["action_type"] = kind
            parts.append(sel)
    out = pd.concat(parts, ignore_index=True)
    out["ticker"] = ticker
    return out[["ticker", "ex_date", "action_type", "value"]]


def spot_check(df):
    """Spot checks for the tickers that were ingested; returns list of (ticker, ex_date, ratio, ok)."""
    splits = df[df.action_type == "split"]
    results = []
    for ticker, ex_date, ratio in SPOT_CHECKS:
        if ticker not in set(df.ticker) and ticker not in set(splits.ticker):
            continue
        hit = splits[(splits.ticker == ticker) & (splits.ex_date == ex_date)]
        results.append((ticker, ex_date, ratio, len(hit) == 1 and float(hit.value.iloc[0]) == ratio))
    return results


def main(argv=None):
    p = base_parser(__doc__.splitlines()[0])
    p.add_argument("--tickers-file", default=str(DEV_UNIVERSE))
    p.add_argument("--tickers", help="comma list; overrides --tickers-file")
    p.add_argument("--batch-size", type=int, default=50)
    p.add_argument("--sleep", type=float, default=1.0, help="seconds between batches")
    args = p.parse_args(argv)

    day = ingestion_date(args)
    tickers = read_tickers(args.tickers_file, args.tickers)
    run_id = meta_log.log_run_start("corporate_actions", logical_date=day, run_id=args.run_id)
    log.info("run_id=%s tickers=%d dt=%s", run_id, len(tickers), day)
    try:
        fs, ingested_at = s3(), utc_now()
        frames, failed, no_actions, paths = [], [], [], []
        for b, chunk in enumerate(batches(tickers, args.batch_size)):
            got = []
            for t in chunk:
                try:
                    df = with_retry(fetch_actions, t, what=f"actions {t}")
                except Exception as e:
                    log.error("actions %s failed: %s", t, e)
                    failed.append(t)
                    continue
                if len(df):
                    got.append(df)
                else:
                    no_actions.append(t)
            if got:
                batch = pd.concat(got, ignore_index=True)
                batch["source"], batch["ingested_at"] = SOURCE, ingested_at
                key = f"raw/corporate_actions/source={SOURCE}/dt={day}/part-{b:03d}.parquet"
                paths.append(write_parquet(batch, key, SCHEMA, fs))
                frames.append(batch)
            time.sleep(args.sleep)
        df = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame(columns=SCHEMA.names)

        n_split = int((df.action_type == "split").sum())
        n_div = int((df.action_type == "dividend").sum())
        log.info("wrote %d rows (%d splits, %d dividends) in %d files; %d tickers without actions, %d failed",
                 len(df), n_split, n_div, len(paths), len(no_actions), len(failed))

        checks = spot_check(df)
        for ticker, ex_date, ratio, ok in checks:
            log.info("spot check %s %s %.1f: %s", ticker, ex_date, ratio, "PASS" if ok else "FAIL")
            meta_log.log_check(run_id, DATASET_ID, "split_spot_check", "major", "warn" if ok else "block", ok,
                               rows_checked=len(df), rows_failed=0 if ok else 1, ticker=ticker,
                               date_from=ex_date, date_to=ex_date, detail={"expected_ratio": ratio})
        blocked = any(not ok for *_, ok in checks)
        meta_log.log_check(run_id, DATASET_ID, "failed_tickers_pct", "minor", "warn",
                           len(failed) / max(len(tickers), 1) < 0.02, rows_checked=len(tickers),
                           rows_failed=len(failed), detail={"failed": failed, "no_actions": no_actions})
        meta_log.log_run_end(run_id, rows_in=len(tickers), rows_out=len(df), rows_quarantined=0,
                             status="blocked" if blocked else "success",
                             error="split spot check failed" if blocked else None)
        return 2 if blocked else 0
    except Exception as e:
        meta_log.log_run_end(run_id, status="failed", error=repr(e))
        raise


if __name__ == "__main__":
    sys.exit(main())
