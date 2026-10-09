"""Builds prototype/prototype.ipynb from the cells below (keeps the notebook diff-able in review).

    .venv/bin/python prototype/build_notebook.py
    .venv/bin/jupyter nbconvert --to notebook --execute --inplace prototype/prototype.ipynb
"""
import pathlib

import nbformat as nbf

CELLS = []


def md(s):
    CELLS.append(nbf.v4.new_markdown_cell(s.strip()))


def code(s):
    CELLS.append(nbf.v4.new_code_cell(s.strip()))


md("""
# #66 Notebook prototype — one workflow, raw vs. split-adjusted

Goal: find workflow and data problems **before** the layer contracts (#20–#23) are frozen.
No Docker, no Airflow — plain pandas on a laptop.

Steps (from the issue):
1. 20 tickers with known problems (splits, FB → META, a delisted bank) and same-sector peers
2. Download from yfinance (Stooq probe included)
3. correlation → cointegration → z-score → backtest on **(a) raw unadjusted** and **(b) split-adjusted** prices
4. One before/after table + the pairs whose verdict flips
5. Extra (#19): estimate full-universe size from 50 random SEC tickers × 10 years

Findings are written up in `prototype/FINDINGS.md`.
""")

code("""
import io, json, os, random, time, warnings, logging
from itertools import combinations
from pathlib import Path

import numpy as np
import pandas as pd
import requests
import yfinance as yf
from statsmodels.tsa.stattools import coint
import matplotlib.pyplot as plt

warnings.filterwarnings("ignore")
logging.getLogger("yfinance").setLevel(logging.CRITICAL)
pd.set_option("display.width", 160)
pd.set_option("display.max_columns", 20)

DATA = Path("data"); DATA.mkdir(exist_ok=True)      # git-ignored cache
TIMINGS = {}

SECTORS = {
    "Semiconductors": ["NVDA", "AMD", "AVGO", "INTC", "QCOM", "MU", "TXN"],
    "Big tech":       ["AAPL", "MSFT", "GOOGL", "META"],
    "Autos":          ["TSLA", "GM", "F"],
    "Banks":          ["JPM", "BAC", "WFC", "FRCB"],   # FRCB = First Republic, delisted 2023-05
    "Beverages":      ["KO", "PEP"],
}
SECTOR_OF = {t: s for s, ts in SECTORS.items() for t in ts}
TICKERS = list(SECTOR_OF)

START, END = "2019-01-01", "2026-10-01"
FORMATION_END = "2022-12-31"           # screen pairs on 2019–2022, trade 2023 → 2026-09
CORR_MIN, COINT_P = 0.5, 0.05
Z_WIN, Z_IN, Z_OUT = 60, 2.0, 0.5
SEC_UA = os.getenv("SEC_USER_AGENT", "PairLake course project pairlake-course@example.com")
len(TICKERS), len(list(c for s in SECTORS.values() for c in combinations(s, 2)))
""")

md("## 1. Download (yfinance, `auto_adjust=False, actions=True`)")

code("""
t0 = time.time()
cache = DATA / "yf_prices.parquet"
if cache.exists():
    long = pd.read_parquet(cache)
else:
    wide = yf.download(TICKERS, start=START, end=END, auto_adjust=False, actions=True,
                       group_by="ticker", progress=False, threads=True)
    long = (wide.stack(level=0, future_stack=True).rename_axis(["trade_date", "ticker"]).reset_index())
    long.columns = [c.lower().replace(" ", "_") for c in long.columns]
    long = long.dropna(subset=["close"])
    long.to_parquet(cache, index=False)
TIMINGS["download_yf"] = time.time() - t0
print(long.dtypes, "\\n")
print(long.groupby("ticker").size().describe())
long.head()
""")

md("""
## 2. What does yfinance's `close` actually contain?

NVDA did a 10:1 split effective 2024-06-10. The real close on 2024-06-07 was ~$1,208.
""")

code("""
long[(long.ticker == "NVDA") & long.trade_date.between("2024-06-05", "2024-06-12")][
    ["trade_date", "ticker", "close", "adj_close", "volume", "dividends", "stock_splits"]]
""")

md("""
**Finding:** with `auto_adjust=False`, `close` is **already split-adjusted** (only `adj_close` adds dividends).
yfinance does not deliver true unadjusted prices — we must rebuild them from `stock_splits`:
`close_unadj(t) = close(t) × Π split_ratio(s) for all splits s with s > t`.
This also means a yfinance `close` downloaded today differs from one downloaded before the next split.
""")

code("""
def unadjust(df):
    df = df.sort_values(["ticker", "trade_date"]).copy()
    ratio = df["stock_splits"].replace(0, 1.0).fillna(1.0)
    # factor(t) = product of ratios of splits strictly after t
    df["split_factor"] = (ratio.groupby(df["ticker"])
                          .transform(lambda r: r[::-1].cumprod()[::-1].shift(-1, fill_value=1.0)))
    for c in ["open", "high", "low", "close"]:
        df[c + "_unadj"] = df[c] * df["split_factor"]
    df["volume_unadj"] = df["volume"] / df["split_factor"]
    return df

px = unadjust(long)
splits = px[px.stock_splits > 0][["ticker", "trade_date", "stock_splits"]]
print(splits.to_string(index=False))
px[(px.ticker == "NVDA") & px.trade_date.between("2024-06-06", "2024-06-11")][
    ["trade_date", "close", "close_unadj", "split_factor"]]
""")

md("## 3. Data-quality probes (what the DQ checks will need to catch)")

code("""
cal = pd.Index(sorted(px.trade_date.unique()))          # union calendar of all 20 tickers
rows = []
for t, g in px.groupby("ticker"):
    d = pd.Index(g.trade_date)
    inside = cal[(cal >= d.min()) & (cal <= d.max())]
    r_unadj = g.close_unadj.pct_change()
    r_adj = g.close.pct_change()
    rows.append({
        "ticker": t, "first": d.min().date(), "last": d.max().date(), "rows": len(g),
        "missing_days": len(inside.difference(d)),
        "null_close": int(g.close.isna().sum()),
        "zero_volume_days": int((g.volume == 0).sum()),
        "jumps_>40%_unadj": int((r_unadj.abs() > 0.4).sum()),
        "jumps_>40%_adj": int((r_adj.abs() > 0.4).sum()),
        "splits": int((g.stock_splits > 0).sum()),
    })
dq = pd.DataFrame(rows).set_index("ticker")
dq
""")

code("""
# every unadjusted jump: explained by a split on the same day?
px["ret_unadj"] = px.groupby("ticker").close_unadj.pct_change()
px["ret_adj"] = px.groupby("ticker").close.pct_change()
jumps = px[px.ret_unadj.abs() > 0.4][["ticker", "trade_date", "ret_unadj", "ret_adj", "stock_splits"]]
jumps["explained_by_split"] = jumps.stock_splits > 0
jumps
""")

md("## 4. Ticker changes, ticker reuse, delisted coverage, second source")

code("""
probe = {
    "FB":   "Meta's old ticker (until 2022-06-08)",
    "META": "Meta's current ticker",
    "SIVB": "Silicon Valley Bank, delisted 2023-03",
    "FRC":  "First Republic, delisted 2023-05",
    "FRCB": "First Republic OTC ticker after delisting",
    "SBNY": "Signature Bank, delisted 2023-03",
    "TWTR": "Twitter, taken private 2022-10",
    "ATVI": "Activision, acquired 2023-10",
    "XLNX": "Xilinx, acquired by AMD 2022-02",
    "CELG": "Celgene, acquired 2019-11",
}
out = []
for t, why in probe.items():
    d = yf.download(t, start="2015-01-01", end=END, auto_adjust=False, progress=False)
    name = None
    if len(d):
        try: name = yf.Ticker(t).info.get("longName")
        except Exception: pass
    out.append({"ticker": t, "expected": why, "rows": len(d),
                "first": d.index.min().date() if len(d) else None,
                "last": d.index.max().date() if len(d) else None, "yahoo_name_today": name})
pd.DataFrame(out)
""")

code("""
# META history: yfinance back-fills the full history under the new ticker
m = px[px.ticker == "META"]
print("META first row:", m.trade_date.min().date(), "rows:", len(m))
""")

code("""
# Stooq: CSV endpoint used to be open (https://stooq.com/q/d/l/?s=nvda.us&i=d)
r = requests.get("https://stooq.com/q/d/l/?s=nvda.us&i=d", headers={"User-Agent": "Mozilla/5.0"}, timeout=30)
print(r.status_code, r.headers.get("content-type"))
print("CSV" if r.text.startswith("Date,") else "NOT CSV →", r.text[:160].replace("\\n", " "))
""")

md("""
## 5. Pair workflow: correlation → cointegration → z-score → backtest

Same code, two variants:
* **raw** — unadjusted close (what a naive loader stores)
* **splitadj** — split-adjusted close

Formation 2019–2022 (contains AAPL/TSLA 2020, NVDA 2021, GOOGL/TSLA 2022 splits); trading 2023 → 2026-09
(contains NVDA and AVGO 10:1 splits in 2024). Pairs only within a sector, key `ticker_a < ticker_b`.
""")

code("""
def pair_funnel(prices: pd.DataFrame, variant: str) -> pd.DataFrame:
    \"\"\"prices: wide frame (trade_date × ticker). Returns one row per pair with stage reached + reject reason.\"\"\"
    form = prices.loc[:FORMATION_END]
    test = prices.loc[FORMATION_END:].iloc[1:]
    rets_form = form.pct_change()
    rows = []
    for sector, ts in SECTORS.items():
        for a, b in combinations(sorted(ts), 2):
            row = {"variant_id": variant, "pair_id": f"{a}-{b}", "sector": sector,
                   "ticker_a": a, "ticker_b": b}
            fa, fb = form[[a, b]].dropna().T.values
            row["n_form"] = len(fa)
            if len(fa) < 250:
                rows.append({**row, "stage": "same_sector", "reject_reason": f"only {len(fa)} formation days"})
                continue
            row["corr"] = rets_form[[a, b]].dropna().corr().iloc[0, 1]
            la, lb = np.log(fa), np.log(fb)
            row["coint_p"] = coint(la, lb)[1]
            beta = np.polyfit(lb, la, 1)[0]
            row["beta"] = beta
            row.update(backtest(test[[a, b]].dropna(), a, b, beta))
            if row["corr"] < CORR_MIN:
                row.update(stage="same_sector", reject_reason=f"corr {row['corr']:.2f} < {CORR_MIN}")
            elif row["coint_p"] >= COINT_P:
                row.update(stage="correlated", reject_reason=f"coint p {row['coint_p']:.3f} ≥ {COINT_P}")
            else:
                row.update(stage="traded" if row["n_trades"] else "cointegrated",
                           reject_reason=None if row["n_trades"] else "no signal in test window")
            rows.append(row)
    return pd.DataFrame(rows)


def backtest(p: pd.DataFrame, a: str, b: str, beta: float) -> dict:
    spread = np.log(p[a]) - beta * np.log(p[b])
    z = (spread - spread.rolling(Z_WIN).mean()) / spread.rolling(Z_WIN).std()
    pos, cur, entries = [], 0, 0
    for v in z.values:
        if cur == 0 and v > Z_IN:  cur, entries = -1, entries + 1
        elif cur == 0 and v < -Z_IN: cur, entries = 1, entries + 1
        elif cur != 0 and abs(v) < Z_OUT: cur = 0
        pos.append(cur)
    pos = pd.Series(pos, index=p.index).shift(1).fillna(0)
    r = p.pct_change()
    pnl = pos * (r[a] - beta * r[b]) / (1 + abs(beta))
    sharpe = pnl.mean() / pnl.std() * np.sqrt(252) if pnl.std() > 0 else 0.0
    return {"n_trades": entries, "sharpe": sharpe, "total_return": (1 + pnl.fillna(0)).prod() - 1,
            "worst_day": pnl.min()}


# FRC was delisted from NYSE on 2023-05-01; afterwards FRCB trades OTC at fractions of a cent.
DELISTED = {"FRCB": "2023-04-28"}   # last NYSE trading day
wide_raw = px.pivot(index="trade_date", columns="ticker", values="close_unadj")
wide_adj = px.pivot(index="trade_date", columns="ticker", values="close")
wide_cut = wide_adj.copy()
for t, last in DELISTED.items():
    wide_cut.loc[wide_cut.index > last, t] = np.nan   # security ends at its delist date
t0 = time.time()
funnel = pd.concat([pair_funnel(wide_raw, "yf_raw"), pair_funnel(wide_adj, "yf_splitadj"),
                    pair_funnel(wide_cut, "yf_splitadj_delistcut")])
TIMINGS["pairs_both_variants"] = time.time() - t0
funnel.groupby("variant_id").stage.value_counts().unstack(fill_value=0)
""")

md("## 6. Before / after")

code("""
STAGES = ["same_sector", "correlated", "cointegrated", "traded"]
def summary(f):
    reached = {s: int((f.stage.map(STAGES.index) >= i).sum()) for i, s in enumerate(STAGES)}
    tr = f[f.stage == "traded"]
    return pd.Series({**{f"pairs_{k}": v for k, v in reached.items()},
                      "trades_on_selected": int(tr.n_trades.sum()),
                      "mean_sharpe_selected": tr.sharpe.mean(),
                      "trades_all_pairs": int(f.n_trades.sum()),
                      "mean_sharpe_all_pairs": f.sharpe.mean(),
                      "worst_day_all_pairs": f.worst_day.min()})
before_after = funnel.groupby("variant_id").apply(summary).T[["yf_raw", "yf_splitadj", "yf_splitadj_delistcut"]]
before_after.round(3)
""")

code("""
cmp = funnel[funnel.variant_id != "yf_splitadj_delistcut"].pivot(index="pair_id", columns="variant_id",
                   values=["stage", "corr", "coint_p", "n_trades", "sharpe"])
cmp.columns = [f"{v}_{c}".replace("yf_", "") for c, v in cmp.columns]
split_tickers = set(splits.ticker)
cmp["touches_split"] = [bool(set(p.split("-")) & split_tickers) for p in cmp.index]
cmp["verdict_flips"] = cmp.raw_stage != cmp.splitadj_stage
flips = cmp[cmp.verdict_flips | (np.sign(cmp.raw_sharpe) != np.sign(cmp.splitadj_sharpe))]
cols = ["touches_split", "raw_stage", "splitadj_stage", "raw_corr", "splitadj_corr",
        "raw_coint_p", "splitadj_coint_p", "raw_n_trades", "splitadj_n_trades", "raw_sharpe", "splitadj_sharpe"]
flips[cols].round(3)
""")

code("""
print("pairs whose stage differs:", int(cmp.verdict_flips.sum()), "of", len(cmp))
print("…of which touch a split ticker:", int((cmp.verdict_flips & cmp.touches_split).sum()))
print("pairs not touching a split with any difference:",
      int(((cmp.raw_corr - cmp.splitadj_corr).abs() > 1e-9)[~cmp.touches_split].sum()))
""")

code("""
# one flipping pair, both variants
show = (flips[flips.touches_split].assign(d=lambda x: (x.raw_sharpe - x.splitadj_sharpe).abs())
        .sort_values("d", ascending=False).index[0])
a, b = show.split("-")
fig, axes = plt.subplots(2, 1, figsize=(11, 6), sharex=True)
for ax, (name, w) in zip(axes, [("raw (unadjusted)", wide_raw), ("split-adjusted", wide_adj)]):
    p = w[[a, b]].dropna()
    beta = np.polyfit(np.log(p.loc[:FORMATION_END, b]), np.log(p.loc[:FORMATION_END, a]), 1)[0]
    s = np.log(p[a]) - beta * np.log(p[b])
    z = (s - s.rolling(Z_WIN).mean()) / s.rolling(Z_WIN).std()
    ax.plot(z.index, z.values, lw=0.8); ax.axhline(Z_IN, ls="--", c="grey"); ax.axhline(-Z_IN, ls="--", c="grey")
    for d in splits[splits.ticker.isin([a, b])].trade_date: ax.axvline(d, c="red", alpha=0.5)
    ax.set_title(f"{show} z-score — {name} (red = split date)"); ax.set_ylim(-8, 8)
plt.tight_layout(); plt.savefig("pair_zscore_raw_vs_adj.png", dpi=110); plt.show()
""")

md("""
### Delisted security after its delist date

Pairs with FRCB score a *high Sharpe* while losing everything: after delisting, sub-penny OTC prices
produce daily returns of several hundred percent. Cutting the series at the delist date fixes the metric.
""")

code("""
fr = funnel[funnel.pair_id.str.contains("FRCB")]
fr.pivot(index="pair_id", columns="variant_id", values=["sharpe", "total_return", "worst_day"]).round(3)
""")

md("## 7. Extra for #19 — full-universe size from 50 random SEC tickers × 10 years")

code("""
t0 = time.time()
sec = requests.get("https://www.sec.gov/files/company_tickers_exchange.json",
                   headers={"User-Agent": SEC_UA}, timeout=30).json()
sec = pd.DataFrame(sec["data"], columns=sec["fields"])
print(sec.exchange.value_counts(dropna=False).to_string())
listed = sec[sec.exchange.isin(["NYSE", "Nasdaq"])]
# common stock only: drop warrants/units/rights/preferreds by symbol shape
common = listed[~listed.ticker.str.contains(r"[-.]|W$|WS$|U$|R$", regex=True)]
print("\\nSEC rows:", len(sec), "| NYSE+Nasdaq:", len(listed), "| common-stock heuristic:", len(common))
""")

code("""
random.seed(694)
sample = random.sample(sorted(common.ticker), 50)
s_start, s_end = "2016-10-01", "2026-10-01"
cache = DATA / "sec_sample_50.parquet"
if cache.exists():
    smp = pd.read_parquet(cache)
else:
    w = yf.download(sample, start=s_start, end=s_end, auto_adjust=False, actions=True,
                    group_by="ticker", progress=False, threads=True)
    smp = w.stack(level=0, future_stack=True).rename_axis(["trade_date", "ticker"]).reset_index().dropna(subset=["Close"])
    smp.to_parquet(cache, index=False)
TIMINGS["download_sec_sample"] = time.time() - t0
per = smp.groupby("ticker").size().reindex(sample, fill_value=0)
full_days = len(pd.bdate_range(s_start, s_end)) - 10 * 9   # ~9 NYSE holidays/yr
est = pd.Series({
    "sample tickers": 50, "tickers with data": int((per > 0).sum()),
    "avg rows/ticker (incl. 0)": per.mean(), "median rows/ticker": per.median(),
    "max possible rows (10y)": full_days,
    "bytes/row (parquet, snappy)": (DATA / "sec_sample_50.parquet").stat().st_size / max(len(smp), 1),
})
est["full universe tickers"] = len(common)
est["est. rows full universe"] = est["avg rows/ticker (incl. 0)"] * len(common)
est["est. parquet MB full"] = est["est. rows full universe"] * est["bytes/row (parquet, snappy)"] / 1e6
est["S&P 500 incl. ~350 delisted × 15y"] = 850 * 252 * 15 * 0.85
est.round(1)
""")

code("""
pd.Series(TIMINGS).round(1).rename("seconds")
""")

nb = nbf.v4.new_notebook(cells=CELLS, metadata={"kernelspec": {"name": "python3", "display_name": "Python 3"}})
nbf.write(nb, pathlib.Path(__file__).with_name("prototype.ipynb"))
print("wrote prototype.ipynb with", len(CELLS), "cells")
