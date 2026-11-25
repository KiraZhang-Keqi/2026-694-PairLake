"""#26: daily prices -> s3://lake/raw/prices/source=<source>/dt=<ingestion date>/part-<start>_<end>-<batch>.parquet

    python -m ingestion.prices --start 2022-01-01 --end 2024-12-31 --tickers-file config/universe_dev.csv
    python -m ingestion.prices --start 2024-06-10 --end 2024-06-10 --source tiingo   # needs TIINGO_API_KEY

`--end` is inclusive. Values are stored as delivered (docs/contracts/raw.md): long format, rows where every
price is NaN are not written, only `source` and `ingested_at` are added. Raw is append-only: a new ingestion
date writes a new `dt=` partition; re-running the same window on the same day replaces its own files.

Failed tickers (no row after 3 tries) go to data/ingestion/failed_tickers/ (local CSV) and to meta
(`failed_tickers_pct` check + run `error` note).

Exit codes: 0 ok, 1 error (run logged as failed), 2 blocked (no rows although the window has NYSE trading days).
"""
import ast
import datetime as dt
import logging
import os
import re
import sys
import time
from pathlib import Path

import pandas as pd
import pyarrow as pa
import requests
import yfinance as yf

from dq import meta_log
from ingestion.common import (DEV_UNIVERSE, ROOT, base_parser, batches, ingestion_date, log, read_tickers, s3,
                              utc_now, with_retry, write_parquet)

SCHEMA = pa.schema([
    ("ticker", pa.string()),
    ("trade_date", pa.date32()),
    ("open", pa.float64()),
    ("high", pa.float64()),
    ("low", pa.float64()),
    ("close", pa.float64()),
    ("adj_close", pa.float64()),
    ("volume", pa.int64()),
    ("dividends", pa.float64()),
    ("stock_splits", pa.float64()),
    ("source", pa.string()),
    ("ingested_at", pa.timestamp("us", tz="UTC")),
])
PRICE_COLS = ["open", "high", "low", "close", "adj_close"]
YF_COLUMNS = {"Open": "open", "High": "high", "Low": "low", "Close": "close", "Adj Close": "adj_close",
              "Volume": "volume", "Dividends": "dividends", "Stock Splits": "stock_splits"}
FAILED_DIR = ROOT / "data" / "ingestion" / "failed_tickers"
FETCH_COLS = ["ticker", "trade_date", *YF_COLUMNS.values()]  # what every fetcher returns, also when empty
TIINGO_API_URL = os.environ.get(
    "TIINGO_API_URL",
    "https://api.tiingo.com/tiingo/daily/{ticker}/prices",
)
TIINGO_TIMEOUT_SECONDS = float(os.environ.get("TIINGO_TIMEOUT_SECONDS", "30"))


# yf.download swallows per-ticker errors and only logs them ("['X', 'Y']: <error>"): a rate-limited ticker looks
# exactly like one that was not listed yet. These messages mean "the source has no data"; all others are errors.
NO_DATA = re.compile(r"possibly delisted|no price data|no timezone found|doesn't exist for startdate|"
                     r"not found|YFPricesMissingError|YFTzMissingError", re.I)
RATE_LIMIT = re.compile(r"YFRateLimitError|too many requests|\b429\b", re.I)


class _YfErrors(logging.Handler):
    """Collects {ticker: error} from the yfinance logger during one download call."""

    def __init__(self):
        super().__init__(logging.ERROR)
        self.by_ticker, self.rate_limited = {}, False

    def emit(self, record):
        msg = record.getMessage().strip()
        self.rate_limited |= bool(RATE_LIMIT.search(msg))
        m = re.match(r"(\[.*?\]): (.*)", msg, re.S)
        if m and not NO_DATA.search(m.group(2)):
            try:
                self.by_ticker.update({str(t).upper(): m.group(2)[:200] for t in ast.literal_eval(m.group(1))})
            except (ValueError, SyntaxError):
                pass


def fetch_yfinance(tickers, start, end):
    """One yf.download call for a batch -> long format (ticker, trade_date, ...).

    Raises on a rate limit (so with_retry backs off); other per-ticker errors are in `.attrs["errors"]`.
    """
    errors, logger = _YfErrors(), logging.getLogger("yfinance")
    logger.addHandler(errors)
    try:
        raw = yf.download(tickers, start=start, end=end + dt.timedelta(days=1), auto_adjust=False, actions=True,
                          group_by="ticker", progress=False, threads=True, multi_level_index=True)
    finally:
        logger.removeHandler(errors)
    if errors.rate_limited:
        raise RuntimeError("yfinance rate limit (429)")
    if raw is None or raw.empty:
        empty = pd.DataFrame(columns=FETCH_COLS)
        empty.attrs["errors"] = errors.by_ticker
        return empty
    long = raw.stack(level=0, future_stack=True).rename_axis(["trade_date", "ticker"]).reset_index()
    long = long.rename(columns=YF_COLUMNS)
    for col in YF_COLUMNS.values():
        if col not in long.columns:
            long[col] = float("nan")
    long["trade_date"] = pd.to_datetime(long["trade_date"]).dt.date
    long.attrs["errors"] = errors.by_ticker
    return long


def fetch_tiingo(tickers, start, end):
    """Tiingo end-of-day prices, one request per ticker (free tier). close = unadjusted, adjClose = split+div."""
    token = os.environ.get("TIINGO_API_KEY")
    if not token:
        raise RuntimeError("TIINGO_API_KEY is not set in infra/.env")
    frames = []
    for t in tickers:
        url = TIINGO_API_URL.format(ticker=t.lower(), ticker_upper=t.upper())

        def request_tiingo():
            return requests.get(
                url,
                params={"startDate": start.isoformat(), "endDate": end.isoformat(), "format": "json"},
                headers={"Authorization": f"Token {token}"},
                timeout=TIINGO_TIMEOUT_SECONDS,
            )

        r = with_retry(
            request_tiingo,
            tries=3,
            base_delay=0.01,
            what=f"Tiingo request {t}",
        )
        if r.status_code == 404:  # unknown ticker: not an error of the run, just no data
            continue
        if r.status_code == 429:
            raise RuntimeError(f"Tiingo rate limit (429) at {t}")
        r.raise_for_status()
        rows = r.json()
        if isinstance(rows, dict):  # an error object instead of rows, e.g. the hourly allocation message
            raise RuntimeError(f"Tiingo error at {t}: {rows.get('detail', rows)}")
        df = pd.DataFrame(rows)
        if df.empty:
            continue
        frames.append(pd.DataFrame({
            "ticker": t,
            "trade_date": pd.to_datetime(df["date"]).dt.date,
            "open": df["open"], "high": df["high"], "low": df["low"], "close": df["close"],
            "adj_close": df["adjClose"], "volume": df["volume"], "dividends": df["divCash"],
            "stock_splits": df["splitFactor"].where(df["splitFactor"] != 1.0, 0.0),  # contract: 0 if none
        }))
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame(columns=FETCH_COLS)


FETCHERS = {"yfinance": fetch_yfinance, "tiingo": fetch_tiingo}


def to_raw(df, source, ingested_at):
    """Contract shape: drop all-NaN price rows, cast, add source/ingested_at."""
    df = df.dropna(subset=PRICE_COLS, how="all").copy()
    df["ticker"] = df["ticker"].astype(str).str.upper()
    df["volume"] = pd.to_numeric(df["volume"], errors="coerce").round().astype("Int64")
    for col in ("dividends", "stock_splits", *PRICE_COLS):
        df[col] = pd.to_numeric(df[col], errors="coerce").astype("float64")
    df["source"], df["ingested_at"] = source, ingested_at
    return df.sort_values(["ticker", "trade_date"])[SCHEMA.names]


def trading_days(start, end):
    """NYSE trading days in [start, end] (falls back to weekdays if pandas_market_calendars is missing)."""
    try:
        import pandas_market_calendars as mcal
        return len(mcal.get_calendar("NYSE").valid_days(start, end))
    except ImportError:
        return len(pd.bdate_range(start, end))


def _has_verified_holiday_no_data(rows_out, trading_count, rate_limit_errors, failed):
    return (
        rows_out == 0
        and trading_count == 0
        and rate_limit_errors == 0
        and bool(failed)
        and all(reason == "no rows in window" for _, reason in failed)
    )


def write_failed_csv(failed, source, day, run_id):
    path = FAILED_DIR / source / f"dt={day}" / f"{run_id}.csv"
    path.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(failed, columns=["ticker", "reason"]).to_csv(path, index=False)
    return path


def ingest(tickers, start, end, *, source="yfinance", day, run_id=None, batch_size=50, sleep=2.0, tag="",
           solo_retry=True, allow_empty=False, base_delay=2.0):
    """Download one window -> raw/prices, with run + check logging. Returns {status, run_id, rows_out, failed}.

    tag          prefix of the file names; keeps two universes with the same window + dt from overwriting each other
    solo_retry   retry every ticker without rows alone (off in the backfill: it retries them in batches)
    allow_empty  zero rows is not a `blocked` run (retry of tickers that may simply not be listed)
    """
    fetch = FETCHERS[source]
    run_id = meta_log.log_run_start(f"prices_{source}", logical_date=day, run_id=run_id)
    dataset_id = f"raw.prices.{source}"
    window = f"{start:%Y%m%d}_{end:%Y%m%d}"
    part = f"part-{tag}-{window}" if tag else f"part-{window}"
    log.info("run_id=%s source=%s tickers=%d window=%s dt=%s", run_id, source, len(tickers), window, day)
    t0 = time.time()
    try:
        fs, ingested_at = s3(), utc_now()
        rows_out, failed, paths, rate_limit_errors = 0, [], [], 0
        for b, chunk in enumerate(batches(tickers, batch_size)):
            try:
                df = with_retry(fetch, chunk, start, end, what=f"batch {b} ({len(chunk)} tickers)",
                                base_delay=base_delay)
            except Exception as e:
                log.error("batch %d failed after retries: %s", b, e)
                rate_limit_errors += "rate" in str(e).lower() or "429" in str(e)
                failed += [(t, f"batch error: {e}") for t in chunk]
                continue
            errors = df.attrs.get("errors", {})
            out = to_raw(df, source, ingested_at)
            # tickers with no row: retry alone once (a transient error inside a batch looks the same)
            for t in sorted(set(chunk) - set(out["ticker"])):
                if not solo_retry:
                    failed.append((t, f"error: {errors[t]}" if t in errors else "no rows in window"))
                    continue
                try:
                    solo = with_retry(fetch, [t], start, end, what=f"ticker {t}", base_delay=base_delay)
                    again = to_raw(solo, source, ingested_at)
                except Exception as e:
                    again, reason = None, f"error: {e}"
                else:
                    err = solo.attrs.get("errors", {}).get(t)
                    reason = f"error: {err}" if err else "no rows in window"
                if again is not None and len(again):
                    out = pd.concat([out, again], ignore_index=True)
                else:
                    failed.append((t, reason))
            if len(out):
                key = f"raw/prices/source={source}/dt={day}/{part}-{b:03d}.parquet"
                paths.append(write_parquet(out, key, SCHEMA, fs))
                rows_out += len(out)
            log.info("batch %d: %d tickers, %d rows", b, len(chunk), len(out))
            time.sleep(sleep)

        trading_count = trading_days(start, end)
        expected_zero_rows = _has_verified_holiday_no_data(
            rows_out, trading_count, rate_limit_errors, failed
        )
        failed_due_to_error = any(
            reason.startswith("batch error:") or reason.startswith("error:")
            for _, reason in failed
        )
        failed_pct = len(failed) / max(len(tickers), 1)
        detail = {"failed": [t for t, _ in failed], "reasons": dict(failed), "files": len(paths),
                  "seconds": round(time.time() - t0, 1), "rate_limit_errors": rate_limit_errors,
                  "window": [start, end], "expected_zero_rows": expected_zero_rows,
                  "trading_days": trading_count}
        meta_log.log_check(run_id, dataset_id, "failed_tickers_pct", "minor", "warn", failed_pct < 0.02,
                           rows_checked=len(tickers), rows_failed=len(failed), detail=detail)
        note = None
        if failed:
            csv = write_failed_csv(failed, source, day, run_id)
            note = f"failed tickers {len(failed)}/{len(tickers)} ({failed_pct:.1%}): {', '.join(t for t, _ in failed)}"
            log.warning("%s -> %s", note, csv)
        if expected_zero_rows:
            note = "NYSE holiday; no trading data expected"
            log.info("%s", note)
        blocked = rows_out == 0 and not allow_empty and trading_count > 0 and not failed_due_to_error
        status = "failed" if failed_due_to_error else ("blocked" if blocked else "success")
        meta_log.log_check(run_id, dataset_id, "row_count_gt", "major", "block" if blocked else "warn",
                           not blocked, rows_checked=rows_out, rows_failed=0, detail={"min_rows": 1})
        meta_log.log_run_end(run_id, rows_in=len(tickers), rows_out=rows_out, rows_quarantined=0,
                             status=status,
                             error=("ingestion API/batch failure" if failed_due_to_error
                                    else ("no rows for a window with trading days" if blocked else note)))
        log.info("done: %d rows, %d files, %d/%d tickers failed, %.0fs", rows_out, len(paths), len(failed),
                 len(tickers), time.time() - t0)
        return {"status": status, "run_id": run_id, "rows_out": rows_out, "failed": failed}
    except Exception as e:
        meta_log.log_run_end(run_id, status="failed", error=repr(e))
        raise


def main(argv=None):
    p = base_parser(__doc__.splitlines()[0])
    p.add_argument("--start", required=True, type=dt.date.fromisoformat)
    p.add_argument("--end", required=True, type=dt.date.fromisoformat, help="inclusive")
    p.add_argument("--source", default="yfinance", choices=sorted(FETCHERS))
    p.add_argument("--tickers-file", default=str(DEV_UNIVERSE))
    p.add_argument("--tickers", help="comma list; overrides --tickers-file")
    p.add_argument("--batch-size", type=int, default=50)
    p.add_argument("--sleep", type=float, default=2.0, help="seconds between batches")
    args = p.parse_args(argv)

    day = ingestion_date(args)
    tickers = read_tickers(args.tickers_file, args.tickers)
    res = ingest(tickers, args.start, args.end, source=args.source, day=day, run_id=args.run_id,
                 batch_size=args.batch_size, sleep=args.sleep)
    return {"success": 0, "failed": 1, "blocked": 2}[res["status"]]


if __name__ == "__main__":
    sys.exit(main())
