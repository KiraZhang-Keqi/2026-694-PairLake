"""#27: security master -> s3://lake/raw/securities/ and s3://lake/raw/ticker_changes/

    python -m ingestion.securities --tickers-file config/universe_dev.csv

Writes three snapshots under dt=<ingestion date> (docs/contracts/raw.md):
  * raw/securities/source=manual/    config/securities_manual.csv (delisted banks no free source has)
  * raw/ticker_changes/source=manual/ config/ticker_changes.csv (FB -> META)
  * raw/securities/source=sec/       SEC company_tickers_exchange.json + SIC from data.sec.gov submissions
                                     (SIC looked up for the --tickers-file universe, or every ticker with --all-sic).
                                     Reads SEC's own files if they were downloaded (see below), else asks SEC
                                     (SEC_USER_AGENT in infra/.env); skipped with a warning if neither is there,
                                     or if SEC answers 403 (the previous SEC snapshot stays the latest).

SEC files saved with a browser, for networks where SEC answers scripts with 403:
  config/company_tickers_exchange.json   https://www.sec.gov/files/company_tickers_exchange.json
  data/sec/submissions.zip               https://www.sec.gov/Archives/edgar/daily-index/bulkdata/submissions.zip

Then checks, per universe ticker (match on ticker or successor_ticker, manual row wins):
  * sector_coverage: SIC -> sector via config/sic_to_sector.csv
  * delisted_price_coverage: raw price rows of every delisted security (count, first/last date, rows after delist)

Exit codes: 0 ok, 1 error (run logged as failed).
"""
import json
import os
import sys
import time
import zipfile

import pandas as pd
import pyarrow as pa
import pyarrow.dataset as ds
import requests

from dq import meta_log
from ingestion.common import (BUCKET, DEV_UNIVERSE, ROOT, base_parser, ingestion_date, log, read_tickers, s3,
                              utc_now, with_retry, write_parquet)

SCHEMA = pa.schema([
    ("ticker", pa.string()),
    ("cik", pa.int64()),
    ("name", pa.string()),
    ("exchange", pa.string()),
    ("sic", pa.int32()),
    ("sic_description", pa.string()),
    ("is_delisted", pa.bool_()),
    ("delist_date", pa.date32()),
    ("successor_ticker", pa.string()),
    ("source", pa.string()),
    ("ingested_at", pa.timestamp("us", tz="UTC")),
])
CHANGES_SCHEMA = pa.schema([
    ("old_ticker", pa.string()),
    ("new_ticker", pa.string()),
    ("change_date", pa.date32()),
    ("cik", pa.int64()),
    ("source", pa.string()),
    ("ingested_at", pa.timestamp("us", tz="UTC")),
])
MANUAL_CSV = ROOT / "config" / "securities_manual.csv"
CHANGES_CSV = ROOT / "config" / "ticker_changes.csv"
SECTORS_CSV = ROOT / "config" / "sic_to_sector.csv"
SEC_TICKERS = "https://www.sec.gov/files/company_tickers_exchange.json"
SEC_SUBMISSIONS = "https://data.sec.gov/submissions/CIK{cik:010d}.json"
LOCAL_TICKERS = ROOT / "config" / "company_tickers_exchange.json"
LOCAL_SUBMISSIONS = ROOT / "data" / "sec" / "submissions.zip"


def load_manual(ingested_at):
    df = pd.read_csv(MANUAL_CSV, dtype={"cik": "Int64", "sic": "Int32"})
    df["delist_date"] = pd.to_datetime(df["delist_date"]).dt.date
    df["is_delisted"] = df["is_delisted"].astype(bool)
    df["source"], df["ingested_at"] = "manual", ingested_at
    return df[SCHEMA.names]


def load_changes(ingested_at):
    df = pd.read_csv(CHANGES_CSV, dtype={"cik": "Int64"})
    df["change_date"] = pd.to_datetime(df["change_date"]).dt.date
    df["source"], df["ingested_at"] = "manual", ingested_at
    return df[CHANGES_SCHEMA.names]


def _sec_get(url, session):
    r = session.get(url, timeout=30)
    if r.status_code == 429:
        raise RuntimeError("SEC rate limit (429)")
    r.raise_for_status()
    time.sleep(0.12)  # SEC fair access: max 10 requests/second
    return r.json()


def sec_available():
    """SEC can be asked (SEC_USER_AGENT) or both of its files were downloaded."""
    return bool(os.getenv("SEC_USER_AGENT")) or (LOCAL_TICKERS.exists() and LOCAL_SUBMISSIONS.exists())


def sec_session():
    session = requests.Session()
    if os.getenv("SEC_USER_AGENT"):
        session.headers["User-Agent"] = os.environ["SEC_USER_AGENT"]
    return session


def _saved(path):
    return f"{path} (saved {time.strftime('%Y-%m-%d', time.gmtime(path.stat().st_mtime))})"


def sec_ticker_list(session):
    """SEC's current ticker list as a DataFrame (cik, name, ticker, exchange): downloaded file first, else SEC."""
    if LOCAL_TICKERS.exists():
        log.info("SEC ticker list from %s", _saved(LOCAL_TICKERS))
        raw = json.loads(LOCAL_TICKERS.read_text())
    else:
        raw = with_retry(_sec_get, SEC_TICKERS, session, what="SEC company_tickers_exchange")
    return pd.DataFrame(raw["data"], columns=raw["fields"])


class Submissions:
    """SEC company records by CIK: from the downloaded submissions.zip, else from data.sec.gov."""

    def __init__(self, session):
        self.session = session
        self.zip = zipfile.ZipFile(LOCAL_SUBMISSIONS) if LOCAL_SUBMISSIONS.exists() else None
        if self.zip:
            log.info("SEC submissions from %s", _saved(LOCAL_SUBMISSIONS))

    def get(self, cik):
        if self.zip:
            try:
                return json.loads(self.zip.read(f"CIK{int(cik):010d}.json"))
            except KeyError:  # company newer than the file
                if not os.getenv("SEC_USER_AGENT"):
                    raise
        return with_retry(_sec_get, SEC_SUBMISSIONS.format(cik=int(cik)), self.session, what=f"SEC CIK {cik}")


def load_sec(ingested_at, sic_tickers):
    """Current SEC ticker list; SIC + description from submissions for tickers in sic_tickers (None = all)."""
    session = sec_session()
    df, submissions = sec_ticker_list(session), Submissions(session)
    df["ticker"] = df["ticker"].str.upper()
    df["sic"], df["sic_description"] = pd.NA, None
    wanted = df if sic_tickers is None else df[df.ticker.isin(sic_tickers)]
    log.info("SEC list: %d rows; looking up SIC for %d CIKs", len(df), wanted.cik.nunique())
    sic = {}
    for cik in wanted.cik.unique():
        try:
            sub = submissions.get(cik)
            sic[cik] = (int(sub["sic"]) if sub.get("sic") else None, sub.get("sicDescription"))
        except Exception as e:
            log.error("SIC lookup CIK %s failed: %s", cik, e)
    df["sic"] = df.cik.map(lambda c: sic.get(c, (None, None))[0]).astype("Int32")
    df["sic_description"] = df.cik.map(lambda c: sic.get(c, (None, None))[1])
    df["cik"] = df["cik"].astype("Int64")
    df["is_delisted"], df["delist_date"], df["successor_ticker"] = False, None, None
    df["source"], df["ingested_at"] = "sec", ingested_at
    return df[SCHEMA.names]


def resolve(universe, securities):
    """One security row per universe ticker: manual before sec, match on ticker or successor_ticker."""
    sec = securities.assign(prio=securities.source.map({"manual": 0}).fillna(1))
    by_ticker = sec.assign(key=sec.ticker)
    by_successor = sec[sec.successor_ticker.notna()].assign(key=lambda d: d.successor_ticker)
    cand = pd.concat([by_ticker, by_successor]).sort_values(["key", "prio"]).drop_duplicates("key")
    return pd.DataFrame({"ticker": universe}).merge(cand.rename(columns={"ticker": "security_ticker"}),
                                                     left_on="ticker", right_on="key", how="left")


def sector_of(sic, ranges):
    if pd.isna(sic):
        return None
    hit = ranges[(ranges.sic_from <= int(sic)) & (ranges.sic_to >= int(sic))]
    return hit.sector.iloc[0] if len(hit) else None


def delisted_coverage(resolved, fs):
    """Raw price rows per delisted security (all yfinance ingestions, latest per key not needed for counts)."""
    delisted = resolved[resolved.is_delisted.fillna(False).astype(bool)]
    if delisted.empty:
        return []
    try:
        prices = ds.dataset(f"{BUCKET}/raw/prices/source=yfinance", filesystem=fs, format="parquet",
                            partitioning="hive").to_table(
            columns=["ticker", "trade_date"], filter=ds.field("ticker").isin(delisted.ticker.tolist())).to_pandas()
    except (FileNotFoundError, OSError):
        prices = pd.DataFrame(columns=["ticker", "trade_date"])
    prices = prices.drop_duplicates()
    out = []
    for _, s in delisted.iterrows():
        p = prices[prices.ticker == s.ticker]
        out.append({"ticker": s.ticker, "security": s.security_ticker,
                    "delist_date": s.delist_date, "rows": len(p),
                    "first": p.trade_date.min() if len(p) else None, "last": p.trade_date.max() if len(p) else None,
                    "rows_after_delist": int((p.trade_date > s.delist_date).sum()) if len(p) else 0})
    return out


def main(argv=None):
    p = base_parser(__doc__.splitlines()[0])
    p.add_argument("--tickers-file", default=str(DEV_UNIVERSE))
    p.add_argument("--tickers", help="comma list; overrides --tickers-file")
    p.add_argument("--all-sic", action="store_true", help="SIC lookup for every SEC ticker (~10 min), not only the universe")
    p.add_argument("--skip-sec", action="store_true")
    args = p.parse_args(argv)

    day = ingestion_date(args)
    universe = read_tickers(args.tickers_file, args.tickers)
    run_id = meta_log.log_run_start("securities", logical_date=day, run_id=args.run_id)
    log.info("run_id=%s universe=%d dt=%s", run_id, len(universe), day)
    try:
        fs, ingested_at = s3(), utc_now()
        manual, changes = load_manual(ingested_at), load_changes(ingested_at)
        write_parquet(manual, f"raw/securities/source=manual/dt={day}/part-0.parquet", SCHEMA, fs)
        write_parquet(changes, f"raw/ticker_changes/source=manual/dt={day}/part-0.parquet", CHANGES_SCHEMA, fs)
        frames, rows_out = [manual], len(manual) + len(changes)

        if args.skip_sec or not sec_available():
            log.warning("SEC part skipped (%s)", "--skip-sec" if args.skip_sec else
                        "SEC_USER_AGENT not set in infra/.env and no downloaded SEC files")
        else:
            try:
                sec = load_sec(ingested_at, None if args.all_sic else set(universe))
            except requests.HTTPError as e:
                if e.response is None or e.response.status_code != 403:
                    raise
                # SEC blocks some networks' scripts; the last SEC snapshot in the lake stays the latest one
                log.warning("SEC part skipped: SEC answered 403 (%s). Download its two files with a browser "
                            "(see the module docstring) to refresh it.", e.response.url)
                sec = None
            if sec is not None:
                write_parquet(sec, f"raw/securities/source=sec/dt={day}/part-0.parquet", SCHEMA, fs)
                frames.append(sec)
                rows_out += len(sec)

        resolved = resolve(universe, pd.concat(frames, ignore_index=True))
        ranges = pd.read_csv(SECTORS_CSV)
        resolved["sector"] = resolved.sic.map(lambda s: sector_of(s, ranges))
        missing = resolved[resolved.sector.isna()].ticker.tolist()
        log.info("sector coverage: %d/%d universe tickers have a sector; missing: %s",
                 len(universe) - len(missing), len(universe), missing[:20])
        meta_log.log_check(run_id, "raw.securities.sec", "sector_coverage", "major", "warn", not missing,
                           rows_checked=len(universe), rows_failed=len(missing),
                           detail={"missing": missing, "by_sector": resolved.sector.value_counts().to_dict()})

        coverage = delisted_coverage(resolved, fs)
        for c in coverage:
            log.info("delisted %-5s (security %s, delisted %s): %d price rows %s -> %s, %d after delist",
                     c["ticker"], c["security"], c["delist_date"], c["rows"], c["first"], c["last"],
                     c["rows_after_delist"])
        meta_log.log_check(run_id, "raw.securities.manual", "delisted_price_coverage", "minor", "warn",
                           all(c["rows"] for c in coverage), rows_checked=len(coverage),
                           rows_failed=sum(not c["rows"] for c in coverage), detail={"securities": coverage})
        meta_log.log_run_end(run_id, rows_in=len(universe), rows_out=rows_out, rows_quarantined=0, status="success")
        return 0
    except Exception as e:
        meta_log.log_run_end(run_id, status="failed", error=repr(e))
        raise


if __name__ == "__main__":
    sys.exit(main())
