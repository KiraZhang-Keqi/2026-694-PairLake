"""#18: data source survey -> numbers for docs/sources.md. Writes nothing to the lake.

    docker compose -f infra/docker-compose.yml exec -T airflow-scheduler \
        python - [basis] [throughput] [delisted] [tiingo] [sec] < experiments/source_survey/survey.py

basis       yfinance auto_adjust=False, actions=True on 20 tickers: is `close` split-adjusted? does `adj_close`
            add dividends?
throughput  100 dev-universe tickers x 5 years in batches of 50 (same fetcher as ingestion/prices.py):
            runtime, failure rate, rate-limit errors; extrapolation to 1,000 tickers and the full universe
delisted    price coverage of known delisted / renamed tickers in yfinance
tiingo      same checks for Tiingo (needs TIINGO_API_KEY)
sec         SEC company_tickers_exchange.json + one submissions call (needs SEC_USER_AGENT)
"""
import datetime as dt
import os
import sys
import time

import pandas as pd
import requests

sys.path.insert(0, "/opt/airflow")
from ingestion.common import batches, read_tickers  # noqa: E402
from ingestion.prices import fetch_tiingo, fetch_yfinance  # noqa: E402

SAMPLE_20 = ["AAPL", "MSFT", "NVDA", "AVGO", "GOOGL", "META", "AMZN", "TSLA", "AMD", "INTC",
             "QCOM", "TXN", "JPM", "BAC", "WFC", "NEE", "DUK", "SO", "XOM", "FRCB"]
DELISTED = ["SIVB", "SBNY", "FRC", "FRCB", "TWTR", "ATVI", "XLNX", "CELG", "FB", "SQ", "XYZ"]
FULL_UNIVERSE = 5842  # NYSE + Nasdaq common stocks on the SEC list (docs/dataset_sizes.md)


def basis(fetch=fetch_yfinance, name="yfinance"):
    df = fetch(SAMPLE_20, dt.date(2019, 1, 1), dt.date(2026, 9, 30))
    df = df.dropna(subset=["close"]).sort_values(["ticker", "trade_date"])
    df["ret_close"] = df.groupby("ticker").close.pct_change()
    splits = df[df.stock_splits.fillna(0) > 0]
    print(f"\n## {name}: price basis on {df.ticker.nunique()}/{len(SAMPLE_20)} tickers, 2019-01 -> 2026-09")
    print(f"rows {len(df)}, splits in window {len(splits)}")
    for _, s in splits.iterrows():
        print(f"  {s.ticker:5} {s.trade_date} ratio {s.stock_splits:g}: close-to-close return on split day "
              f"{s.ret_close:+.1%}  (unadjusted would be ~{1 / s.stock_splits - 1:+.0%})")
    jumps = splits[splits.ret_close.abs() > 0.4]
    print(f"  split days with |close return| > 40 %: {len(jumps)} -> close is "
          f"{'NOT split-adjusted' if len(jumps) == len(splits) else 'split-adjusted' if len(jumps) == 0 else 'mixed'}")
    last = df.groupby("ticker").head(1)
    ratio = (last.adj_close / last.close).describe()
    print(f"  adj_close / close on first day: min {ratio['min']:.3f} median {ratio['50%']:.3f} max {ratio['max']:.3f}"
          " (< 1 = dividends folded in)")
    nvda = df[(df.ticker == "NVDA") & (df.trade_date == dt.date(2024, 6, 7))]
    if len(nvda):
        print(f"  NVDA 2024-06-07 close {nvda.close.iloc[0]:.2f} (real traded close: 1208.88)")


def throughput(n=100, years=5, batch_size=50, sleep=2.0):
    tickers = read_tickers("/opt/airflow/config/universe_dev.csv")[:n]
    end = dt.date(2024, 12, 31)
    start = dt.date(end.year - years + 1, 1, 1)
    print(f"\n## yfinance throughput: {len(tickers)} tickers x {years} years ({start} -> {end}), "
          f"batches of {batch_size}, sleep {sleep}s")
    t0, rows, failed, errors = time.time(), 0, [], []
    for chunk in batches(tickers, batch_size):
        t1 = time.time()
        try:
            df = fetch_yfinance(chunk, start, end).dropna(subset=["close"])
        except Exception as e:  # rate limit shows up as an exception from yfinance >= 0.2.5x
            errors.append(repr(e))
            failed += chunk
            continue
        rows += len(df)
        failed += sorted(set(chunk) - set(df.ticker))
        print(f"  batch {len(chunk)} tickers: {len(df)} rows in {time.time() - t1:.1f}s")
        time.sleep(sleep)
    secs = time.time() - t0
    per_ticker = secs / len(tickers)
    print(f"  total {secs:.1f}s, {rows} rows, failed {len(failed)}/{len(tickers)} ({len(failed) / len(tickers):.1%}): "
          f"{failed}, rate-limit/other errors: {len(errors)} {errors[:2]}")
    print(f"  extrapolated (same pacing): 1,000 tickers ~{per_ticker * 1000 / 60:.1f} min, "
          f"{FULL_UNIVERSE:,} tickers ~{per_ticker * FULL_UNIVERSE / 60:.1f} min "
          f"(one request per batch, so time grows with tickers; more years add rows, not requests)")


def delisted(fetch=fetch_yfinance, name="yfinance"):
    print(f"\n## {name}: delisted / renamed tickers, 2019-01 -> 2026-09")
    for t in DELISTED:
        try:
            df = fetch([t], dt.date(2019, 1, 1), dt.date(2026, 9, 30)).dropna(subset=["close"])
        except Exception as e:
            print(f"  {t:5} error {e!r}")
            continue
        if df.empty:
            print(f"  {t:5} 0 rows")
        else:
            print(f"  {t:5} {len(df):5} rows {df.trade_date.min()} -> {df.trade_date.max()}")


def tiingo():
    if not os.getenv("TIINGO_API_KEY"):
        print("\n## tiingo: skipped (TIINGO_API_KEY not set)")
        return
    t0 = time.time()
    basis(fetch_tiingo, "tiingo")
    delisted(fetch_tiingo, "tiingo")
    print(f"  tiingo checks took {time.time() - t0:.0f}s")


def sec():
    ua = os.getenv("SEC_USER_AGENT")
    if not ua:
        print("\n## sec: skipped (SEC_USER_AGENT not set)")
        return
    h = {"User-Agent": ua}
    raw = requests.get("https://www.sec.gov/files/company_tickers_exchange.json", headers=h, timeout=30).json()
    df = pd.DataFrame(raw["data"], columns=raw["fields"])
    print(f"\n## sec: company_tickers_exchange.json {len(df)} rows; by exchange {df.exchange.value_counts(dropna=False).to_dict()}")
    sub = requests.get("https://data.sec.gov/submissions/CIK0001045810.json", headers=h, timeout=30).json()
    print(f"  submissions NVDA: sic {sub.get('sic')} '{sub.get('sicDescription')}', tickers {sub.get('tickers')}")
    for cik in (719739, 1326801):
        s = requests.get(f"https://data.sec.gov/submissions/CIK{cik:010d}.json", headers=h, timeout=30).json()
        print(f"  CIK {cik}: {s.get('name')} sic {s.get('sic')} tickers {s.get('tickers')} formerNames "
              f"{[f['name'] for f in s.get('formerNames', [])][:3]}")


if __name__ == "__main__":
    steps = sys.argv[1:] or ["basis", "throughput", "delisted", "tiingo", "sec"]
    for step in steps:
        globals()[step]()
