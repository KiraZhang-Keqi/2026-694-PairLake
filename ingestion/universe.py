"""#27 (#37, #63): build config/universe_milestone.csv and config/universe_full.csv.

    python -m ingestion.universe                     # SEC_USER_AGENT (infra/.env), or SEC's files saved with a
                                                     # browser (see ingestion/securities.py); needs network
    python -m ingestion.universe --milestone-size 1500 --out-dir /tmp/universes

full       every NYSE + Nasdaq common stock on today's SEC list (one ticker per CIK, has a SIC code)
           + S&P 500 members that left the index since --pit-from and are not on the SEC list any more
milestone  the first --milestone-size companies of the same list (SEC order = roughly market cap)
Both contain every row of config/universe_dev.csv, so dev results stay a subset.

Columns: those of universe_dev.csv + `index_exit` (last day in the S&P 500, only role = sp500_former).
index_exit is NOT a delist date (most leavers keep trading); delist dates stay in config/securities_manual.csv.

Every filter step prints how many rows it removed. SIC codes come from data/sec/submissions.zip if it is there.
Otherwise they are looked up at SEC and cached in data/sec/sic_cache.json, so an interrupted run resumes. Nothing is
written unless every lookup succeeded.

Exit codes: 0 ok, 1 error (no SEC access, lookups failed).
"""
import argparse
import json
import sys
from pathlib import Path

import pandas as pd

from ingestion.common import DEV_UNIVERSE, ROOT, log, with_retry
from ingestion.securities import (CHANGES_CSV, MANUAL_CSV, SECTORS_CSV, Submissions, sec_available, sec_session,
                                  sec_ticker_list, sector_of)

SP500_URL = "https://raw.githubusercontent.com/fja05680/sp500/master/sp500_ticker_start_end.csv"
SIC_CACHE = ROOT / "data" / "sec" / "sic_cache.json"
COLUMNS = ["ticker", "cik", "name", "exchange", "sic", "sector", "role", "scenario", "index_exit"]


def common_stocks(sec):
    """SEC list -> one common-stock ticker per company, in SEC order. Returns (frame, funnel)."""
    funnel = [("SEC list", len(sec))]

    def step(name, df):
        funnel.append((name, len(df)))
        return df

    sec = sec[sec.exchange.isin(["NYSE", "Nasdaq"])]
    sec = step("NYSE + Nasdaq", sec)
    # BRK-B (single letter after the dash) is a share class; BAC-PK, X-WT, X-UN are preferreds / warrants / units
    sec = step("no preferreds, warrants, units, rights (dash suffix)",
               sec[sec.ticker.str.fullmatch(r"[A-Z]+(-[A-K])?")])
    # Nasdaq's fifth-letter convention. Only 5-letter symbols: a plain [WUR]$ also drops NOW, MU, PLTR, UBER, LOW.
    sec = step("no 5-letter Nasdaq warrants / units / rights",
               sec[~((sec.exchange == "Nasdaq") & sec.ticker.str.fullmatch(r"[A-Z]{4}[WUR]"))])
    sec = step("one ticker per CIK", sec.drop_duplicates("cik"))
    return sec, funnel


def lookup_sics(ciks, session, cache_path=SIC_CACHE):
    """{cik: sic or None} from SEC submissions, cached on disk. Raises if any lookup failed."""
    submissions = Submissions(session)
    if submissions.zip:  # local and complete: neither read nor written to the cache, which may be older
        sics, failed = {}, []
        for cik in ciks:
            try:
                sub = submissions.get(cik)
                sics[cik] = int(sub["sic"]) if sub.get("sic") else None
            except Exception as e:
                log.error("SIC lookup CIK %s failed: %s", cik, e)
                failed.append(cik)
                if len(failed) >= 20:
                    break  # an outdated file: do not fall back to thousands of SEC requests
        if failed:
            raise RuntimeError(f"{len(failed)} CIKs without a record (first: {failed[:5]}); "
                               "download a current submissions.zip")
        return sics
    cache = json.loads(cache_path.read_text()) if cache_path.exists() else {}
    todo, failed = [c for c in ciks if str(c) not in cache], []
    log.info("SIC: %d cached, %d to look up (~%.0f min)", len(ciks) - len(todo), len(todo), len(todo) * 0.2 / 60)

    def save():
        cache_path.parent.mkdir(parents=True, exist_ok=True)
        tmp = cache_path.with_suffix(".tmp")
        tmp.write_text(json.dumps(cache))
        tmp.replace(cache_path)

    try:
        for i, cik in enumerate(todo, 1):
            try:
                sub = submissions.get(cik)
                cache[str(cik)] = int(sub["sic"]) if sub.get("sic") else None
            except Exception as e:
                log.error("SIC lookup CIK %s failed: %s", cik, e)
                failed.append(cik)
                if len(failed) >= 20 and len(failed) == i:
                    break  # nothing works (blocked / offline): stop instead of failing 5,000 times
            if i % 250 == 0:
                save()
                log.info("SIC: %d/%d", i, len(todo))
    finally:
        save()
    if failed:
        raise RuntimeError(f"{len(failed)} SIC lookups failed (first: {failed[:5]}); run again, the cache resumes")
    return {c: cache[str(c)] for c in ciks}


def former_members(sp500, pit_from, exclude):
    """S&P 500 leavers since pit_from that no other row covers -> ticker, index_exit."""
    sp = sp500.assign(ticker=sp500.ticker.str.upper().str.replace(".", "-", regex=False))
    still_in = set(sp[sp.end_date.isna()].ticker)
    last = sp.dropna(subset=["end_date"]).groupby("ticker").end_date.max()
    last = last[(last >= pit_from) & ~last.index.isin(still_in | exclude)]
    return pd.DataFrame({"ticker": last.index, "index_exit": last.values})


def build(sec_all, sics, sp500, dev, manual, changes, ranges, *, milestone_size, pit_from):
    """Pure part: returns ({name: frame}, funnel)."""
    stocks, funnel = common_stocks(sec_all)
    stocks = stocks.assign(sic=stocks.cik.map(sics).astype("Int64"))
    stocks = stocks[stocks.sic.notna()]
    funnel.append(("has a SIC code (drops ETFs / funds)", len(stocks)))
    stocks = stocks.assign(sector=stocks.sic.map(lambda s: sector_of(s, ranges)), role="sector_member")
    stocks = stocks[~stocks.ticker.isin(dev.ticker)]

    # symbols somebody else owns today: listed (maybe reused), renamed (FB), or delisted with a manual row
    exclude = set(sec_all.ticker) | set(dev.ticker) | set(manual.ticker) | set(changes.old_ticker)
    former = former_members(sp500, pit_from, exclude).assign(role="sp500_former", exchange="unknown")

    def frame(*parts):
        df = pd.concat([p.reindex(columns=COLUMNS).astype(object) for p in parts], ignore_index=True)
        df["cik"], df["sic"] = df["cik"].astype("Int64"), df["sic"].astype("Int64")
        assert not df.ticker.duplicated().any(), "duplicate tickers"
        return df

    n_top = max(milestone_size - len(dev), 0)
    out = {"milestone": frame(dev, stocks.head(n_top)), "full": frame(dev, stocks, former)}
    return out, funnel


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--milestone-size", type=int, default=1200, help="tickers in the milestone universe, dev included")
    p.add_argument("--pit-from", default="2016-10-01", help="add S&P 500 members that left on or after this date")
    p.add_argument("--pit-file", default=SP500_URL, help="sp500_ticker_start_end.csv (URL or path)")
    p.add_argument("--out-dir", type=Path, default=ROOT / "config")
    args = p.parse_args(argv)

    if not sec_available():
        log.error("SEC_USER_AGENT is not set in infra/.env (SEC answers 403 without a contact) and the SEC files are "
                  "not downloaded (ingestion/securities.py)")
        return 1
    session = sec_session()
    try:
        sec = sec_ticker_list(session)
        sec["ticker"] = sec.ticker.str.upper()
        sics = lookup_sics(common_stocks(sec)[0].cik.tolist(), session)
        sp500 = with_retry(pd.read_csv, args.pit_file, what="S&P 500 membership list")
    except Exception as e:
        log.error("%s", e)
        return 1
    out, funnel = build(sec, sics, sp500, pd.read_csv(DEV_UNIVERSE), pd.read_csv(MANUAL_CSV),
                        pd.read_csv(CHANGES_CSV), pd.read_csv(SECTORS_CSV),
                        milestone_size=args.milestone_size, pit_from=args.pit_from)
    for name, n in funnel:
        print(f"{n:>7,}  {name}")
    args.out_dir.mkdir(parents=True, exist_ok=True)
    for name, df in out.items():
        path = args.out_dir / f"universe_{name}.csv"
        df.to_csv(path, index=False)
        print(f"\n{len(df):,} tickers -> {path}")
        print(df.role.value_counts().to_string())
        print(df.sector.fillna("(none)").value_counts().to_string())
    return 0


if __name__ == "__main__":
    sys.exit(main())
