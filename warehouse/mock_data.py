"""Demo warehouse with MOCK pair results, so the dashboard (#9) can be built before #39-#43 deliver real ones.

    python warehouse/mock_data.py                      # -> /opt/warehouse/demo.duckdb
    python warehouse/mock_data.py --db /tmp/demo.duckdb

Everything is synthetic but follows the contracts and runs through the real code paths:
  * prices      15 tickers, 3 sectors, 2019-2024; true prices = sector factor + group random walk + OU noise, so the
                pairs inside a group are cointegrated. Real split dates/ratios (NVDA 10:1 2024-06-10, AVGO 10:1
                2024-07-15, ...), FB -> META on 2022-06-09, First Republic collapse and delisting 2023-05-01,
                missing INTC days, one bad Tiingo print.
  * variants    each of config/variants.yml is derived from the true prices by its flags (split_adjust,
                gap_policy, ticker_mapping, universe_mode, source), like the staging jobs would.
  * pairs       same-sector pairs -> correlation -> Engle-Granger (ADF on OLS residuals, MacKinnon-interpolated p) ->
                rolling z-score signals -> backtest grid; curated parquet in the contract's layout.
  * warehouse   loaded with warehouse/load_curated.py (#44) into a fresh DuckDB file with mock dimensions.
  * meta        mock pipeline runs + DQ check results (incl. the issues above), impact from dq/impact.py (#69),
                then warehouse/refresh_summaries.py (#46) builds the summary tables.

Signals are written for the default parameter set only (lb60_in2.0_out0.5); the backtest has the full grid.
The dashboard shows a "mock data" banner whenever it reads this file.
"""
import argparse
import datetime as dt
import json
import shutil
import sys
import tempfile
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))  # noqa: E402
from warehouse.common import apply_ddl  # noqa: E402

START, END = dt.date(2019, 1, 2), dt.date(2024, 12, 31)
FORMATION = (dt.date(2019, 1, 2), dt.date(2022, 12, 30))
TEST = (dt.date(2023, 1, 3), dt.date(2024, 12, 31))
CORR_MIN, COINT_MAX, MIN_OBS = 0.5, 0.05, 250
DEFAULT_PARAM = "lb60_in2.0_out0.5"
GRID = [(lb, ez, xz) for lb in (30, 60, 90) for ez in (1.5, 2.0, 2.5) for xz in (0.0, 0.5)]

SECTORS = {"Technology": ["AAPL", "MSFT", "GOOGL", "META", "NVDA", "AMD", "AVGO", "INTC", "QCOM", "TXN"],
           "Financials": ["BAC", "JPM", "WFC", "C", "FRCB"],
           "Consumer Discretionary": ["F", "GM", "TSLA"]}
GROUPS = [["AMD", "AVGO", "NVDA"], ["QCOM", "TXN", "INTC"], ["GOOGL", "META"], ["BAC", "JPM", "FRCB"], ["F", "GM"]]
SPLITS = [("AAPL", "2020-08-31", 4), ("TSLA", "2020-08-31", 5), ("NVDA", "2021-07-20", 4), ("GOOGL", "2022-07-18", 20),
          ("TSLA", "2022-08-25", 3), ("NVDA", "2024-06-10", 10), ("AVGO", "2024-07-15", 10)]
START_PRICE = {"AAPL": 157, "MSFT": 101, "GOOGL": 1045, "META": 135, "NVDA": 136, "AMD": 18, "AVGO": 250, "INTC": 47,
               "QCOM": 57, "TXN": 95, "BAC": 25, "JPM": 99, "WFC": 46, "C": 52, "FRCB": 87, "F": 7.9, "GM": 33,
               "TSLA": 310}
NAMES = {"AAPL": "Apple Inc.", "MSFT": "Microsoft Corp", "GOOGL": "Alphabet Inc.", "META": "Meta Platforms",
         "NVDA": "NVIDIA Corp", "AMD": "Advanced Micro Devices", "AVGO": "Broadcom Inc.", "INTC": "Intel Corp",
         "QCOM": "Qualcomm Inc", "TXN": "Texas Instruments", "BAC": "Bank of America", "JPM": "JPMorgan Chase",
         "WFC": "Wells Fargo", "C": "Citigroup", "FRCB": "First Republic Bank", "F": "Ford Motor", "GM": "General Motors",
         "TSLA": "Tesla Inc"}
META_CHANGE = dt.date(2022, 6, 9)       # FB -> META
FRC_DELIST = dt.date(2023, 5, 1)        # last trading day on NYSE
TIINGO_BAD = ("QCOM", dt.date(2023, 9, 14), 1.35)


# ---------------------------------------------------------------- prices

def trading_days():
    days = pd.bdate_range(START, END)
    holidays = {(1, 1), (7, 4), (12, 25)}
    return [d.date() for d in days if (d.month, d.day) not in holidays]


def true_prices(days, rng):
    """Split-adjusted 'true' close per ticker (DataFrame index=date)."""
    n = len(days)
    out = {}
    group_of = {t: i for i, g in enumerate(GROUPS) for t in g}
    group_rw = {i: np.cumsum(rng.normal(0, 0.009, n)) for i in range(len(GROUPS))}
    for sector, tickers in SECTORS.items():
        factor = np.cumsum(rng.normal(0.0003, 0.011, n))
        for t in tickers:
            ou = np.zeros(n)
            for k in range(1, n):
                ou[k] = 0.96 * ou[k - 1] + rng.normal(0, 0.008)
            if t in group_of:
                idio = group_rw[group_of[t]] + ou
            else:
                idio = np.cumsum(rng.normal(0, 0.012, n)) + ou
            out[t] = START_PRICE[t] * np.exp(factor * rng.uniform(0.9, 1.1) + idio)
    df = pd.DataFrame(out, index=pd.Index(days, name="trade_date"))
    # AVGO runs up into its split (the "fake win" in the raw variant, prototype finding)
    i0, i1 = days.index(dt.date(2024, 6, 3)), days.index(dt.date(2024, 7, 12))
    df.iloc[i0:i1 + 1, df.columns.get_loc("AVGO")] *= np.linspace(1, 1.25, i1 - i0 + 1)
    df.iloc[i1 + 1:, df.columns.get_loc("AVGO")] *= np.linspace(1.25, 1.0, len(days) - i1 - 1)
    # First Republic: run in March 2023, sub-dollar after the failure
    k = days.index(dt.date(2023, 3, 1))
    frc = df["FRCB"].to_numpy(copy=True)
    tail = np.concatenate([np.linspace(1, 0.08, 45), np.full(n - k - 45, 0.08)])
    frc[k:] = frc[k] * tail * np.exp(np.cumsum(rng.normal(0, 0.05, n - k)))
    after = [d > FRC_DELIST for d in days]
    frc[after] = np.clip(frc[after] * 0.01, 0.0005, 0.04)  # OTC sub-penny ticks
    df["FRCB"] = frc
    return df


def split_factor_series(days):
    """Cumulative factor to turn adjusted into unadjusted prices: product of the ratios of splits after the day."""
    f = pd.DataFrame(1.0, index=pd.Index(days, name="trade_date"), columns=[t for s in SECTORS.values() for t in s])
    for t, d, r in SPLITS:
        f.loc[f.index < dt.date.fromisoformat(d), t] *= r
    return f


def variant_prices(true, variants, rng):
    """{variant_id: long DataFrame ticker, trade_date, adj_close, ret_1d} as staging would produce it."""
    days = list(true.index)
    unadj_factor = split_factor_series(days)
    intc_gaps = set(rng.choice([d for d in days if d.year in (2020, 2021, 2023)], 40, replace=False))
    out = {}
    for vid, v in variants.items():
        px = true.copy()
        if v["source"] == "tiingo":
            px *= np.exp(rng.normal(0, 0.0007, px.shape))
            t, d, m = TIINGO_BAD
            px.loc[d, t] *= m
        if not v["split_adjust"]:
            px = px * unadj_factor
        long = px.stack().rename("adj_close").reset_index().rename(columns={"level_1": "ticker"})
        if v["universe_mode"] == "survivors":
            long = long[long.ticker != "FRCB"]
        else:
            long = long[(long.ticker != "FRCB") | (long.trade_date <= FRC_DELIST)]
        if not v["ticker_mapping"]:  # META's own history only; FB is a different symbol outside the universe
            long = long[(long.ticker != "META") | (long.trade_date >= META_CHANGE)]
        gap = (long.ticker == "INTC") & long.trade_date.isin(intc_gaps)
        if v["gap_policy"] == "none":
            long = long[~gap]
        else:  # ffill_1: one-day gaps get the previous close (all mock gaps are single days)
            long = long.copy()
            long.loc[gap, "adj_close"] = np.nan
            long["adj_close"] = long.groupby("ticker").adj_close.ffill(limit=1)
        long = long.sort_values(["ticker", "trade_date"])
        long["ret_1d"] = long.groupby("ticker").adj_close.pct_change()
        out[vid] = long.reset_index(drop=True)
    return out, sorted(intc_gaps)


# ---------------------------------------------------------------- pairs

def adf_pvalue(resid):
    """Engle-Granger: ADF t-stat (no lags) of the residuals, p from MacKinnon critical values (2 variables)."""
    y = np.diff(resid)
    x = resid[:-1] - resid[:-1].mean()
    beta = (x @ y) / (x @ x)
    e = y - beta * x
    se = np.sqrt((e @ e) / (len(y) - 2) / (x @ x))
    t = beta / se
    pts = [(-6.0, 0.0001), (-4.5, 0.002), (-3.90, 0.01), (-3.34, 0.05), (-3.04, 0.10), (-2.5, 0.30), (-2.0, 0.55),
           (-1.5, 0.78), (0.0, 0.99), (3.0, 1.0)]
    return float(np.interp(t, [p[0] for p in pts], [p[1] for p in pts]))


def backtest(dates, la, lb, pa, pb, h, lookback, entry, exit_, test_start):
    """Signals + metrics for one pair and parameter set; P&L of day t uses the position of t-1."""
    spread = la - h * lb
    s = pd.Series(spread)
    mean = s.rolling(lookback).mean().to_numpy()
    std = s.rolling(lookback).std().to_numpy()
    z = (spread - mean) / std
    ra = np.concatenate([[np.nan], pa[1:] / pa[:-1] - 1])
    rb = np.concatenate([[np.nan], pb[1:] / pb[:-1] - 1])
    in_test = np.array([d >= test_start for d in dates])
    idx = np.where(in_test)[0]
    pos, prev = np.zeros(len(dates), dtype=int), 0
    sig, pnl, trades = [], [], 0
    for k in idx:
        zk = z[k]
        if np.isnan(zk):
            label = "HOLD"
        elif zk < -entry:
            label = "LONG_SPREAD"
        elif zk > entry:
            label = "SHORT_SPREAD"
        elif abs(zk) < exit_ or (exit_ == 0 and ((prev == 1 and zk >= 0) or (prev == -1 and zk <= 0))):
            label = "EXIT"
        else:
            label = "HOLD"
        pnl.append(prev * (ra[k] - h * rb[k]) / (1 + abs(h)) if prev else 0.0)
        cur = prev
        if prev == 0 and label in ("LONG_SPREAD", "SHORT_SPREAD"):
            cur, trades = (1 if label == "LONG_SPREAD" else -1), trades + 1
        elif prev != 0 and (label == "EXIT" or (prev == 1 and zk > -exit_) or (prev == -1 and zk < exit_)):
            cur = 0
        pos[k] = cur
        prev = cur
        sig.append(label)
    pnl = np.nan_to_num(np.array(pnl))
    equity = np.cumprod(1 + pnl)
    std_p = pnl.std()
    metrics = dict(n_days=len(idx), n_trades=trades, days_in_market=int((pos[idx] != 0).sum()),
                   total_return=float(equity[-1] - 1) if len(equity) else 0.0,
                   sharpe=float(pnl.mean() / std_p * np.sqrt(252)) if std_p > 0 else None,
                   max_drawdown=float((equity / np.maximum.accumulate(equity) - 1).min()) if len(equity) else 0.0,
                   worst_day=float(pnl.min()) if len(pnl) else 0.0)
    signals = pd.DataFrame({"trade_date": [dates[k] for k in idx], "price_a": pa[idx], "price_b": pb[idx],
                            "spread": spread[idx], "spread_mean": mean[idx], "spread_std": std[idx], "zscore": z[idx],
                            "signal": sig, "position": pos[idx]})
    return metrics, signals


def pair_results(prices, variant_id, run_id):
    """Curated tables (dict of DataFrames) for one variant."""
    wide = prices.pivot(index="trade_date", columns="ticker", values="adj_close")
    rets = prices.pivot(index="trade_date", columns="ticker", values="ret_1d")
    funnel, stats, signals, bts = [], [], [], []
    for sector, tickers in SECTORS.items():
        tickers = sorted(t for t in tickers if t in wide.columns)
        for i, a in enumerate(tickers):
            for b in tickers[i + 1:]:
                pair_id = f"{a}:{b}"
                base = dict(variant_id=variant_id, run_id=run_id, pair_id=pair_id, ticker_a=a, ticker_b=b,
                            sector=sector, formation_start=FORMATION[0], formation_end=FORMATION[1],
                            corr_threshold=CORR_MIN, coint_threshold=COINT_MAX)
                f = wide.loc[FORMATION[0]:FORMATION[1], [a, b]].dropna()
                fr = rets.loc[FORMATION[0]:FORMATION[1], [a, b]].dropna()
                n_obs = len(f)
                row = {**base, "n_obs": n_obs, "corr": None, "coint_pvalue": None}
                if n_obs < MIN_OBS:
                    funnel.append({**row, "stage_reached": "same_sector", "reject_reason": "insufficient_history",
                                   "reject_detail": f"n_obs {n_obs} < {MIN_OBS}"})
                    continue
                corr = float(fr[a].corr(fr[b]))
                row["corr"] = corr
                if corr < CORR_MIN:
                    funnel.append({**row, "stage_reached": "same_sector", "reject_reason": "corr_below_threshold",
                                   "reject_detail": f"corr {corr:.2f} < {CORR_MIN:.2f}"})
                    continue
                la, lb = np.log(f[a].to_numpy()), np.log(f[b].to_numpy())
                h, c = np.polyfit(lb, la, 1)
                resid = la - h * lb - c
                p = adf_pvalue(resid)
                row["coint_pvalue"] = p
                if p >= COINT_MAX:
                    funnel.append({**row, "stage_reached": "correlated", "reject_reason": "coint_pvalue_above_threshold",
                                   "reject_detail": f"coint p {p:.3f} ≥ {COINT_MAX}"})
                    continue
                ar = np.polyfit(resid[:-1], resid[1:], 1)[0]
                stats.append({**{k: base[k] for k in ("variant_id", "run_id", "pair_id", "ticker_a", "ticker_b",
                                                      "formation_start", "formation_end")},
                              "n_obs": n_obs, "corr": corr, "hedge_ratio": float(h), "intercept": float(c),
                              "coint_pvalue": p, "half_life": float(-np.log(2) / np.log(ar)) if 0 < ar < 1 else None,
                              "spread_mean": float(resid.mean() + c), "spread_std": float(resid.std())})
                full = wide[[a, b]].dropna()
                dates = list(full.index)
                pa, pb = full[a].to_numpy(), full[b].to_numpy()
                traded = False
                for lb_, ez, xz in GRID:
                    pid = f"lb{lb_}_in{ez}_out{xz}"
                    m, sg = backtest(dates, np.log(pa), np.log(pb), pa, pb, h, lb_, ez, xz, TEST[0])
                    if not len(sg):
                        continue
                    bts.append(dict(variant_id=variant_id, run_id=run_id, pair_id=pair_id, param_set_id=pid,
                                    lookback=lb_, entry_z=ez, exit_z=xz, test_start=sg.trade_date.iloc[0],
                                    test_end=sg.trade_date.iloc[-1], **m))
                    if pid == DEFAULT_PARAM:
                        traded = m["n_trades"] > 0
                        signals.append(sg.assign(variant_id=variant_id, run_id=run_id, pair_id=pair_id,
                                                 param_set_id=pid))
                funnel.append({**row, "stage_reached": "traded" if traded else "cointegrated",
                               "reject_reason": None if traded else "no_signal",
                               "reject_detail": None if traded else f"no entry with {DEFAULT_PARAM}"})
    return {"pair_funnel": pd.DataFrame(funnel), "pair_stats": pd.DataFrame(stats),
            "signals": pd.concat(signals, ignore_index=True) if signals else pd.DataFrame(),
            "backtest": pd.DataFrame(bts)}


# ---------------------------------------------------------------- dimensions + meta

def load_dims(con, days, variants):
    cal = pd.DataFrame({"d": pd.date_range(dt.date(2018, 12, 1), dt.date(2025, 1, 31), freq="D").date})
    tset = set(days)
    cal["is_trading_day"] = cal.d.isin(tset)
    con.register("cal", cal)
    con.execute("""
        INSERT OR REPLACE INTO dim_date
        WITH me AS (SELECT max(d) AS d FROM cal WHERE is_trading_day GROUP BY year(d), month(d))
        SELECT CAST(strftime(cal.d, '%Y%m%d') AS INTEGER), cal.d, year(cal.d), quarter(cal.d), month(cal.d),
               day(cal.d), isodow(cal.d), cal.is_trading_day, me.d IS NOT NULL
        FROM cal LEFT JOIN me USING (d)""")
    con.execute("DELETE FROM dim_sector")
    for i, s in enumerate(sorted(SECTORS), 1):
        con.execute("INSERT INTO dim_sector VALUES (?, ?)", [i, s])
    con.execute("DELETE FROM dim_variant")
    for i, (vid, v) in enumerate(sorted(variants.items()), 1):
        con.execute("INSERT INTO dim_variant VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                    [i, vid, v["source"], v["cleaning_profile"], v["split_adjust"], v["gap_policy"],
                     v["ticker_mapping"], v["dq_exclusions"], v["universe_mode"], v.get("description"),
                     v.get("config_hash")])
    con.execute("DELETE FROM dim_security")
    lo, hi = dt.date(1900, 1, 1), dt.date(9999, 12, 31)
    key = 0
    for sector, tickers in SECTORS.items():
        sk = sorted(SECTORS).index(sector) + 1
        for t in tickers:
            versions = [(t, lo, hi)]
            if t == "META":
                versions = [("FB", lo, META_CHANGE - dt.timedelta(days=1)), ("META", META_CHANGE, hi)]
            if t == "FRCB":
                versions = [("FRC", lo, FRC_DELIST), ("FRCB", FRC_DELIST + dt.timedelta(days=1), hi)]
            for j, (sym, a, b) in enumerate(versions):
                key += 1
                con.execute("INSERT INTO dim_security VALUES (?,?,?,?,?,?,?,?,?,?)",
                            [key, f"T{versions[0][0]}", sym, None, NAMES[t], sk, a, b, j == len(versions) - 1,
                             FRC_DELIST if t == "FRCB" else None])


def mock_meta(variants, intc_gaps, prices):
    """(pipeline_runs, dq_check_results) DataFrames: three daily DAG runs with the DQ issues of the scenarios."""
    runs, checks = [], []
    rid = [0]
    base_day = dt.date(2026, 11, 16)

    def run(day, task, variant=None, status="success", rows=(None, None, 0), error=None, dur=40, try_=1):
        run_id = f"pairlake_daily.{task}.{day}.{try_}"
        start = dt.datetime.combine(day, dt.time(6, 0)) + dt.timedelta(minutes=len(runs) % 60)
        runs.append(dict(run_id=run_id, dag_id="pairlake_daily", task_id=task, variant_id=variant,
                         logical_date=day, started_at=start, ended_at=start + dt.timedelta(seconds=dur),
                         status=status, rows_in=rows[0], rows_out=rows[1], rows_quarantined=rows[2], error=error,
                         git_sha="mock000"))
        return run_id, start

    def check(run, dataset, name, severity, action, passed, variant=None, ticker=None, d0=None, d1=None,
              detail=None, failed=0, checked=None, qpath=None):
        rid[0] += 1
        checks.append(dict(result_id=rid[0], run_id=run[0], variant_id=variant, dataset_id=dataset, check_name=name,
                           severity=severity, action=action, passed=passed, rows_checked=checked,
                           rows_failed=failed, ticker=ticker, date_from=d0, date_to=d1,
                           detail=json.dumps(detail) if detail else None, quarantine_path=qpath,
                           checked_at=run[1] + dt.timedelta(seconds=30)))

    for k, day in enumerate([base_day, base_day + dt.timedelta(days=1), base_day + dt.timedelta(days=2)]):
        r = run(day, "ingest_prices_yfinance", rows=(18, 1566 * 18, 0))
        for name in ("schema", "not_null", "unique_key", "positive_price"):
            check(r, "raw.prices.yfinance", name, "critical", "block", True, checked=1566 * 18)
        if k == 1:
            run(day, "ingest_prices_tiingo", status="failed", error="HTTPError 429: Too Many Requests", dur=12)
            r = run(day, "ingest_prices_tiingo", rows=(18, 1566 * 18, 0), try_=2)
        else:
            r = run(day, "ingest_prices_tiingo", rows=(18, 1566 * 18, 0))
        check(r, "raw.prices.tiingo", "not_null", "critical", "block", True, checked=1566 * 18)
        r = run(day, "ingest_securities", rows=(18, 18, 0))
        check(r, "raw.securities.manual", "delisted_price_coverage", "minor", "warn", True, checked=1)
        for vid, v in sorted(variants.items()):
            n = len(prices[vid])
            q = 0
            r = run(day, f"clean_prices__{vid}", vid, rows=(n, n, 0))
            check(r, "staging.prices_clean", "unique_key", "critical", "block", True, vid, checked=n)
            # price_jump: unadjusted splits left in (warn) vs. fixed by split adjustment
            for t, d, ratio in SPLITS:
                d = dt.date.fromisoformat(d)
                if v["split_adjust"]:
                    check(r, "staging.prices", "price_jump", "major", "fix", False, vid, t, d, d,
                          {"reason": "split_adjusted", "ratio": ratio}, 1, n)
                else:
                    check(r, "staging.prices", "price_jump", "major", "warn", False, vid, t, d, d,
                          {"reason": "split_not_adjusted", "ret_1d": round(1 / ratio - 1, 3), "ratio": ratio}, 1, n)
            if v["source"] == "tiingo":
                t, d, m = TIINGO_BAD
                check(r, "staging.prices", "price_jump", "major", "warn", False, vid, t, d, d,
                      {"reason": "no_corporate_action", "ret_1d": round(m - 1, 3)}, 1, n)
                check(r, "staging.prices", "source_disagreement", "major", "warn", False, vid, t, d, d,
                      {"other_source": "yfinance", "close_diff_pct": round(100 * (m - 1), 1)}, 1, n)
            else:
                check(r, "staging.prices", "source_disagreement", "major", "warn", True, vid, checked=n)
            # missing days: INTC gaps
            gaps = pd.Series(intc_gaps)
            blocks = gaps.groupby(pd.to_datetime(gaps).dt.year).agg(["min", "max", "count"])
            for _, b in blocks.iterrows():
                fill = v["gap_policy"] != "none"
                check(r, "staging.prices", "missing_days", "minor", "fix" if fill else "warn", False, vid, "INTC",
                      b["min"], b["max"], {"missing": int(b["count"]), "gap_policy": v["gap_policy"]},
                      int(b["count"]), n)
            # ticker change
            if v["ticker_mapping"]:
                check(r, "staging.prices", "ticker_change", "major", "fix", False, vid, "META", START,
                      META_CHANGE - dt.timedelta(days=1), {"old_ticker": "FB", "mapped": True}, 860, n)
            else:
                check(r, "staging.prices", "ticker_change", "major", "warn", False, vid, "META", START,
                      META_CHANGE - dt.timedelta(days=1), {"old_ticker": "FB", "mapped": False,
                                                           "note": "META history starts 2022-06-09"}, 860, n)
            # universe / delisting
            if v["universe_mode"] == "survivors":
                check(r, "staging.prices", "universe_filter", "minor", "warn", False, vid, "FRCB", START, FRC_DELIST,
                      {"reason": "security is delisted", "universe_mode": "survivors"}, 1090, n)
            else:
                q = 420
                check(r, "staging.prices", "after_delist", "critical", "quarantine", False, vid, "FRCB",
                      FRC_DELIST + dt.timedelta(days=1), END, {"delist_date": str(FRC_DELIST), "max_close": 0.04},
                      q, n, f"s3://lake/quarantine/staging/variant_id={vid}/check=after_delist/")
            run(day, f"adjust_prices__{vid}", vid, rows=(n, n - q, q))
            if k == 2 and vid == "yf_clean_survivors":
                r = run(day, f"load_prices__{vid}", vid, status="blocked", rows=(n, 0, None),
                        error="security_resolved: 1 rows (NVDA)")
                check(r, "wh.fact_daily_price", "security_resolved", "critical", "block", False, vid, "NVDA",
                      dt.date(2024, 6, 10), dt.date(2024, 6, 10), None, 1, n)
                r = run(day, f"load_prices__{vid}", vid, rows=(n, n - q, 0), try_=2)
            else:
                r = run(day, f"load_prices__{vid}", vid, rows=(n, n - q, 0))
            for name in ("security_resolved", "date_resolved", "unique_key"):
                check(r, "wh.fact_daily_price", name, "critical", "block", True, vid, checked=n)
            run(day, f"pairs__{vid}", vid, rows=(n, 58, 0), dur=180)
            r = run(day, f"load_curated__{vid}", vid, rows=(58, 58, 0))
            check(r, "wh.fact_pair_funnel", "unique_key", "critical", "block", True, vid, checked=58)
        run(day, "dq_impact", rows=(len([c for c in checks if not c["passed"]]), None, 0))
        run(day, "refresh_summaries", dur=8)
    return pd.DataFrame(runs), pd.DataFrame(checks)


def build(db, keep_curated=None):
    import duckdb
    from dq.impact import IMPACT_COLS, compute, group_scenarios, load_scenarios
    from dq.variants import load as load_variants
    from warehouse import load_curated, refresh_summaries

    rng = np.random.default_rng(694)
    variants = load_variants()
    days = trading_days()
    true = true_prices(days, rng)
    prices, intc_gaps = variant_prices(true, variants, rng)

    db = Path(db)
    if db.exists():
        db.unlink()
    con = duckdb.connect(str(db))
    apply_ddl(con)
    load_dims(con, days, variants)

    tmp = Path(keep_curated or tempfile.mkdtemp(prefix="pairlake_mock_curated_"))
    try:
        for vid in sorted(variants):
            run_id = f"pairlake_daily.pairs__{vid}.2026-11-18.1"
            tables = pair_results(prices[vid], vid, run_id)
            for t, df in tables.items():
                if df.empty:
                    continue
                d = tmp / t / f"variant_id={vid}"
                d.mkdir(parents=True, exist_ok=True)
                con.register("df", df.drop(columns=["variant_id"]))
                con.execute(f"COPY (SELECT * FROM df) TO '{d / 'part-0.parquet'}' (FORMAT parquet)")
                con.unregister("df")
            f = tables["pair_funnel"]
            print(f"[mock] {vid:<24} pairs {len(f)}: " + ", ".join(
                f"{s} {n}" for s, n in f.stage_reached.value_counts().items()))
            load_curated.run(con, load_curated._NoMeta(), f"pairlake_daily.load_curated__{vid}.2026-11-18.1", vid,
                             load_curated.ORDER, tmp)
    finally:
        if not keep_curated:
            shutil.rmtree(tmp, ignore_errors=True)

    runs, checks = mock_meta(variants, intc_gaps, prices)
    con.register("r", runs)
    con.register("c", checks)
    con.execute("CREATE OR REPLACE TABLE meta_pipeline_runs AS SELECT * FROM r")
    con.execute("CREATE OR REPLACE TABLE meta_dq_check_results AS SELECT * FROM c")
    vdf = pd.DataFrame([{"variant_id": k, **{c: v.get(c) for c in ("source", "cleaning_profile", "universe_mode",
                                                                   "gap_policy", "split_adjust", "ticker_mapping",
                                                                   "dq_exclusions", "description", "config_hash")}}
                        for k, v in variants.items()])
    con.register("v", vdf)
    con.execute("CREATE OR REPLACE TABLE meta_data_variants AS SELECT *, now()::TIMESTAMP AS created_at FROM v")

    # issues of the last DAG run only (one row per problem, as the inspector shows the latest state)
    last = runs.logical_date.max()
    issues = checks[~checks.passed & checks.run_id.str.contains(str(last))]
    impact = []
    for (before, after), (_, sc_checks) in group_scenarios(load_scenarios()).items():
        impact.append(compute(con, issues, before, after, sc_checks))
    imp = pd.concat(impact, ignore_index=True)
    imp.insert(0, "impact_id", range(1, len(imp) + 1))
    imp["run_id"] = f"pairlake_daily.dq_impact.{last}.1"
    con.register("imp", imp[["impact_id"] + IMPACT_COLS + ["run_id"]])
    con.execute("CREATE OR REPLACE TABLE meta_dq_issue_impact AS SELECT * FROM imp")
    counts = refresh_summaries.refresh(con, "mock")
    con.execute("CHECKPOINT")
    con.close()
    print(f"[mock] impact rows {len(imp)}, verdict changes {int(imp.verdict_changed.sum())}")
    for t, n in counts.items():
        print(f"  {t:<26} {n:>7} rows")
    print(f"[mock] wrote {db}")


def main(argv=None):
    import os
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--db", default=os.path.join(os.getenv("WAREHOUSE_DIR", "/opt/warehouse"), "demo.duckdb"))
    p.add_argument("--keep-curated", help="also keep the mock curated parquet in this folder")
    args = p.parse_args(argv)
    build(args.db, args.keep_curated)
    return 0


if __name__ == "__main__":
    sys.exit(main())
