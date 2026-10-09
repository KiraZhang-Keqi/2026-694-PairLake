"""#19: build config/universe_dev.csv — the ~200-ticker development universe.

    python config/build_universe_dev.py            # needs network; caches SEC responses in data/sec/
    python config/build_universe_dev.py --measure  # also downloads the dev window from yfinance and
                                                   # prints rows, gaps and Parquet size (docs/dataset_sizes.md)

Rule (agreed in #19):
  * two sectors by SEC SIC code: Technology (large) and Utilities (small)
  * plus every scenario ticker and its same-sector peers (splits, FB -> META, delisted banks, gaps)
  * dev window 2022-01-01 -> 2024-12-31 (see docs/dataset_sizes.md for why)

SEC asks for a User-Agent with a contact email: set SEC_USER_AGENT="PairLake <you@example.com>".
"""
import json
import os
import time
from pathlib import Path

import pandas as pd
import requests

ROOT = Path(__file__).resolve().parents[1]
CACHE = ROOT / "data" / "sec"
OUT = ROOT / "config" / "universe_dev.csv"
UA = {"User-Agent": os.getenv("SEC_USER_AGENT", "PairLake course project pairlake-course@example.com")}

TOP_N = 1500          # SEC list is ordered by market cap; SIC lookups only for the top N
N_TECH = 120
N_UTIL = 55
DEV_START, DEV_END = "2022-01-01", "2025-01-01"

# SIC -> sector. Simplified on purpose; full map lives with the security master (#27).
SECTOR_RANGES = [
    ("Technology", 3570, 3579),   # computers & office equipment
    ("Technology", 3600, 3699),   # electronic equipment incl. 3674 semiconductors
    ("Technology", 7370, 7379),   # software & IT services
    ("Utilities", 4900, 4991),    # electric, gas, water, combined
    ("Financials", 6020, 6029),   # commercial banks
    ("Consumer Discretionary", 3711, 3711),  # motor vehicles
]

# Scenario tickers (#66 FINDINGS, #72–#76) -> forced into the universe with their peers.
SCENARIOS = {
    "NVDA": "split 10:1 2024-06-10",
    "AVGO": "split 10:1 2024-07-15",
    "GOOGL": "split 20:1 2022-07-18",
    "TSLA": "split 3:1 2022-08-25",
    "AAPL": "split 4:1 2020-08-31 (outside dev window, kept as large-cap anchor)",
    "META": "ticker change FB -> META 2022-06-09; FB reused by an ETF 2025-06",
    "FRCB": "First Republic, delisted NYSE 2023-05-01, OTC history in yfinance",
    "SIVB": "Silicon Valley Bank, delisted 2023-03; no yfinance data (needs second source)",
    "SBNY": "Signature Bank, delisted 2023-03; yfinance only from 2024-08",
}
PEERS = {  # same-sector peers for scenario tickers outside Technology / Utilities
    "TSLA": ["GM", "F"],
    "FRCB": ["JPM", "BAC", "WFC", "C", "USB", "PNC", "KEY", "ZION", "WAL", "FITB"],
}
# Today's large caps that were not listed yet in the dev window (0 rows 2022–2024, found with --measure).
# Building a past universe from today's list is look-ahead bias — the point-in-time variant fixes this.
NOT_LISTED_IN_WINDOW = {"BSP", "CBRS", "CRWV", "FPS", "INIO", "Q", "QNT", "SNDK", "VG"}

MANUAL = {  # not (or no longer) on the SEC list; FRC and SBNY filed with the FDIC, not the SEC
    "FRCB": (None, "First Republic Bank", "Financials", 6022),
    "SIVB": (719739, "SVB Financial Group", "Financials", 6022),
    "SBNY": (None, "Signature Bank", "Financials", 6022),
}


def get_json(url: str, path: Path):
    if path.exists():
        return json.loads(path.read_text())
    r = requests.get(url, headers=UA, timeout=30)
    r.raise_for_status()
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(r.text)
    time.sleep(0.12)  # SEC fair-access limit is 10 requests/second
    return r.json()


def sector_of(sic):
    if sic is None or pd.isna(sic):
        return None
    for name, lo, hi in SECTOR_RANGES:
        if lo <= int(sic) <= hi:
            return name
    return "Other"


def main():
    raw = get_json("https://www.sec.gov/files/company_tickers_exchange.json", CACHE / "company_tickers_exchange.json")
    sec = pd.DataFrame(raw["data"], columns=raw["fields"]).reset_index(names="sec_rank")
    sec = sec[sec.exchange.isin(["NYSE", "Nasdaq"])]
    sec = sec[~sec.ticker.str.contains(r"[-.]|W$|WS$|U$|R$", regex=True)]   # drop warrants, units, rights, preferreds
    sec = sec.drop_duplicates("cik")                                          # one share class per company

    must = set(SCENARIOS) | {p for ps in PEERS.values() for p in ps}
    top = sec[(sec.sec_rank < TOP_N) | sec.ticker.isin(must)].copy()
    sics = []
    for cik in top.cik:
        sub = get_json(f"https://data.sec.gov/submissions/CIK{cik:010d}.json", CACHE / f"CIK{cik:010d}.json")
        sics.append(int(sub["sic"]) if sub.get("sic") else None)
    top["sic"] = sics
    top["sector"] = top.sic.map(sector_of)

    top = top[~top.ticker.isin(NOT_LISTED_IN_WINDOW)]
    tech = top[top.sector == "Technology"].nsmallest(N_TECH, "sec_rank")
    util = top[top.sector == "Utilities"].nsmallest(N_UTIL, "sec_rank")
    forced = top[top.ticker.isin(must)]
    uni = pd.concat([tech, util, forced]).drop_duplicates("ticker")
    for t, (cik, name, sector, sic) in MANUAL.items():
        if t not in set(uni.ticker):
            uni = pd.concat([uni, pd.DataFrame([{"ticker": t, "cik": cik, "name": name, "exchange": "delisted",
                                                  "sic": sic, "sector": sector, "sec_rank": None}])])

    uni["scenario"] = uni.ticker.map(SCENARIOS)
    peer_of = {p: s for s, ps in PEERS.items() for p in ps}
    uni["role"] = ["scenario" if t in SCENARIOS else "scenario_peer" if t in peer_of else "sector_member"
                   for t in uni.ticker]
    uni["cik"] = uni.cik.astype("Int64")
    uni["sic"] = uni.sic.astype("Int64")
    uni = uni.sort_values(["sector", "ticker"])[["ticker", "cik", "name", "exchange", "sic", "sector", "role", "scenario"]]
    uni.to_csv(OUT, index=False)
    print(uni.groupby(["sector", "role"]).size().to_string())
    print(f"\n{len(uni)} tickers -> {OUT.relative_to(ROOT)}")
    return uni


def measure(uni: pd.DataFrame):
    import yfinance as yf

    wide = yf.download(list(uni.ticker), start=DEV_START, end=DEV_END, auto_adjust=False, actions=True,
                       group_by="ticker", progress=False, threads=True)
    px = wide.stack(level=0, future_stack=True).rename_axis(["trade_date", "ticker"]).reset_index()
    px = px.dropna(subset=["Close"])
    path = CACHE.parent / "universe_dev_prices.parquet"
    px.to_parquet(path, index=False)

    cal = pd.Index(sorted(px.trade_date.unique()))
    per = px.groupby("ticker").trade_date.agg(["size", "min", "max"]).reindex(uni.ticker)
    gaps = {}
    for t, g in px.groupby("ticker"):
        inside = cal[(cal >= g.trade_date.min()) & (cal <= g.trade_date.max())]
        gaps[t] = len(inside) - len(g)
    per["gaps"] = pd.Series(gaps)
    print(f"\ntrading days in window: {len(cal)}")
    print(f"tickers with data: {per['size'].notna().sum()} / {len(uni)}; rows: {len(px):,}")
    print(f"parquet: {path.stat().st_size / 1e6:.1f} MB ({path.stat().st_size / len(px):.1f} bytes/row)")
    print("no data:", sorted(per[per['size'].isna()].index))
    short = per[per["size"] < len(cal) * 0.95].dropna(subset=["size"])
    print("partial history (<95% of window):\n", short.to_string())
    print("internal gaps:\n", per[per.gaps > 0][["size", "gaps"]].to_string())


if __name__ == "__main__":
    import sys

    u = main()
    if "--measure" in sys.argv:
        measure(u)
