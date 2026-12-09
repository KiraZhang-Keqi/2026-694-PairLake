"""#55: gap distribution + three gap-fill policies compared on rolling z-scores and on pair verdicts.

    python experiments/gaps/run.py [--db /opt/warehouse/pairlake.duckdb] [--seed 55]

1. Distribution: missing trading days per ticker (NYSE calendar, between a ticker's first and last row) in the
   variants without gap filling, 2022-2024; and every logged `missing_days` issue by length.
2. Policies, on injected gaps (the real 2022-24 data has almost none, see README): starting from the gap-free clean
   prices of the dev universe (yf_clean_survivors), remove a share of each ticker's trading days (runs of 1-3 days,
   seeded), then rebuild every correlated pair (the 160 that pass correlation on clean data) under
     drop     the day stays missing; the next return spans the gap (gap_policy `none`)
     ffill    every gap is filled with the previous close, return 0 (`ffill_n` without a limit)
     exclude  as drop, but a rolling z whose 60-day window contains a gap is null (no signal), and a pair with a leg
              missing more than 5 % of its formation days is excluded from screening
   and compare with the truth (no gaps): screening verdict (corr >= 0.8 on daily returns, >= 250 observations,
   Engle-Granger p < 0.05 on log prices, as spark_jobs/pair_candidates.py / pair_cointegration.py), test-window
   z-score (lookback 60), positions (enter |z| > 2, exit |z| < 0.5) and the sign of a simplified Sharpe.
Formation 2022-01-03 .. 2023-12-29, test 2024 (as the real run). Writes results/distribution.csv, gap_lengths.csv,
policies.csv, summary.md, distribution.svg and chart.svg.
"""
import argparse
import csv
import os
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd
from statsmodels.tsa.stattools import coint

HERE = Path(__file__).resolve().parent
OUT = HERE / "results"
FORM, TEST = (pd.Timestamp("2022-01-03"), pd.Timestamp("2023-12-29")), (pd.Timestamp("2024-01-02"), pd.Timestamp("2024-12-31"))
CORR, PMAX, MIN_OBS, LB, ENTRY, EXIT, EXCL = 0.8, 0.05, 250, 60, 2.0, 0.5, 0.05
RATES = (0.01, 0.03, 0.05)
POLICIES = ("drop", "ffill", "exclude")
INK, MUTED = "#121212", "#6f6e68"
COLORS = {"drop": "#b5452a", "ffill": "#1b365d", "exclude": "#3f6e5a"}


def distribution(con):
    per_ticker = con.execute("""
        WITH px AS (SELECT v.variant_id, p.source_ticker AS ticker, d.date, p.is_filled
                    FROM fact_daily_price p JOIN dim_variant v USING (variant_key) JOIN dim_date d USING (date_key)
                    WHERE d.date BETWEEN '2022-01-03' AND '2024-12-31'),
             span AS (SELECT variant_id, ticker, min(date) AS f, max(date) AS l,
                             count(*) FILTER (WHERE NOT is_filled) AS real_days, count(*) FILTER (WHERE is_filled) AS filled
                      FROM px GROUP BY ALL)
        SELECT s.*, (SELECT count(*) FROM dim_date dd WHERE dd.is_trading_day AND dd.date BETWEEN s.f AND s.l) AS expected
        FROM span s""").df()
    per_ticker["missing"] = per_ticker.expected - per_ticker.real_days
    per_ticker["missing_pct"] = 100 * per_ticker.missing / per_ticker.expected
    summary = per_ticker.groupby("variant_id").agg(
        tickers=("ticker", "count"), with_gaps=("missing", lambda m: int((m > 0).sum())),
        missing_days=("missing", "sum"), filled_rows=("filled", "sum"), max_missing_pct=("missing_pct", "max"),
        p99_missing_pct=("missing_pct", lambda x: x.quantile(0.99))).reset_index()
    lengths = con.execute("""
        WITH i AS (SELECT variant_id, ticker, date_from, date_to, action FROM meta_dq_check_results
                   WHERE check_name = 'missing_days' AND NOT passed
                   QUALIFY row_number() OVER (PARTITION BY variant_id, ticker, date_from, date_to ORDER BY result_id DESC) = 1)
        SELECT variant_id, action,
               (SELECT count(*) FROM dim_date dd WHERE dd.is_trading_day AND dd.date BETWEEN i.date_from AND i.date_to) AS gap_days,
               count(*) AS issues
        FROM i GROUP BY ALL ORDER BY variant_id, gap_days""").df()
    return summary, lengths, per_ticker


def dist_chart(per_ticker, path):
    """Histogram of missing-day % per ticker, one row of bars per variant group."""
    bins = [(0, 0, "0 %"), (0, 0.1, "0–0.1 %"), (0.1, 0.3, "0.1–0.3 %"), (0.3, 1, "0.3–1 %"), (1, 100, "> 1 %")]
    groups = [("yfinance, no gap fill (raw, splitadj)", "yf_splitadj_survivors"),
              ("yfinance, clean (ffill_1 after quarantine)", "yf_clean_survivors"),
              ("Tiingo, clean", "tiingo_clean_survivors")]
    W, LEFT, TOP, BW, GAP, PH = 820, 60, 70, 110, 24, 120
    H = TOP + len(groups) * (PH + 50)
    s = [f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" font-family="IBM Plex Sans, Helvetica, '
         'Arial, sans-serif" font-size="12" role="img" aria-label="Missing trading days per ticker">',
         f'<rect width="{W}" height="{H}" fill="#fff"/>',
         f'<text x="0" y="18" font-size="15" font-weight="700" fill="{INK}">Missing trading days per ticker, 2022–2024</text>',
         f'<text x="0" y="38" fill="{MUTED}">Number of tickers per share of missing NYSE days (between first and last row); '
         'log scale</text>']
    for gi, (title, vid) in enumerate(groups):
        d = per_ticker[per_ticker.variant_id == vid].missing_pct
        counts = [int((d == 0).sum()) if lo == hi == 0 else int(((d > lo) & (d <= hi)).sum()) for lo, hi, _ in bins]
        y0 = TOP + gi * (PH + 50)
        s.append(f'<text x="0" y="{y0}" font-weight="700" fill="{INK}">{title} — {len(d):,} tickers</text>')
        mx = np.log10(max(counts) + 1)
        for i, ((_, _, lab), n) in enumerate(zip(bins, counts)):
            h = (PH - 30) * (np.log10(n + 1) / mx if mx else 0)
            x = LEFT + i * (BW + GAP)
            base = y0 + PH - 10
            s.append(f'<rect x="{x}" y="{base - h:.1f}" width="{BW}" height="{h:.1f}" fill="{COLORS["ffill"]}"/>')
            s.append(f'<text x="{x + BW / 2}" y="{base - h - 4:.1f}" text-anchor="middle" fill="{INK}">{n:,}</text>')
            s.append(f'<text x="{x + BW / 2}" y="{base + 14}" text-anchor="middle" fill="{MUTED}">{lab}</text>')
    s.append("</svg>")
    path.write_text("\n".join(s) + "\n")


def load_truth(con):
    px = con.execute("""
        SELECT p.source_ticker AS ticker, d.date AS trade_date, p.adj_close
        FROM fact_daily_price p JOIN dim_variant v USING (variant_key) JOIN dim_date d USING (date_key)
        WHERE v.variant_id = 'yf_clean_survivors' AND d.date BETWEEN '2021-12-01' AND '2024-12-31'""").df()
    px["trade_date"] = pd.to_datetime(px.trade_date)
    pairs = con.execute("""SELECT pair_id FROM summary_variant_compare
                           WHERE variant_id = 'yf_clean_survivors' AND stage_rank >= 2""").df().pair_id.tolist()
    return px.pivot(index="trade_date", columns="ticker", values="adj_close").sort_index(), pairs


def inject(prices, rate, rng):
    """Remove ~rate of each ticker's trading days inside 2022-2024, in runs of 1-3 days; returns a mask (True = gap)."""
    mask = pd.DataFrame(False, index=prices.index, columns=prices.columns)
    days = prices.index[(prices.index >= FORM[0])]
    for t in prices.columns:
        have = np.flatnonzero(prices.loc[days, t].notna().values)
        if len(have) < 10:
            continue
        target, removed = int(round(rate * len(have))), 0
        while removed < target:
            start = rng.integers(1, len(have) - 4)
            run = int(rng.integers(1, 4))
            idx = have[start:start + run]
            mask.loc[days[idx], t] = True
            removed += len(idx)
    return mask


def leg(prices, mask, t, policy):
    """One ticker under a policy, as staging leaves it: (adj_close, ret_1d, gap) on the ticker's own rows.
    ret_1d is computed per ticker before pairing (spark_jobs/adjust_prices.py), so after a dropped day it spans
    the gap; ffill rows get ret_1d = 0 and the next real row the catch-up move."""
    px = prices[t].dropna()
    gap = mask[t].reindex(px.index, fill_value=False) if mask is not None else pd.Series(False, index=px.index)
    if policy == "ffill":
        kept = px.where(~gap).ffill()
    else:
        kept = px[~gap]
    out = pd.DataFrame({"p": kept, "ret": np.log(kept).diff()})
    # the row right after a removed day: its return (drop) or window (exclude) covers the gap
    after_gap = gap.astype(int).cumsum().reindex(out.index).diff().fillna(0) > 0
    out["gap"] = gap.reindex(out.index).fillna(False) | after_gap
    return out, float(gap.loc[FORM[0]:FORM[1]].mean())


def pair_frame(prices, mask, a, b, policy):
    la, fa = leg(prices, mask, a, policy)
    lb, fb = leg(prices, mask, b, policy)
    df = la.join(lb, how="inner", lsuffix="_a", rsuffix="_b")   # aligned days, as the pair jobs join them
    return df.rename(columns={"p_a": "a", "p_b": "b"}).assign(gap=df.gap_a | df.gap_b), max(fa, fb)


def evaluate(frame, policy):
    df, gap_share = frame
    form = df.loc[FORM[0]:FORM[1]]
    rets = form[["ret_a", "ret_b"]].dropna()
    res = {"n_obs": len(form), "corr": rets.ret_a.corr(rets.ret_b) if len(rets) > 2 else np.nan}
    none = {"p": np.nan, "z": None, "pos": None, "sharpe": np.nan}
    if policy == "exclude" and gap_share > EXCL:
        return {**res, **none, "stage": "excluded"}
    if len(form) < MIN_OBS or len(rets) < MIN_OBS:
        return {**res, **none, "stage": "insufficient_history"}
    if not res["corr"] >= CORR:
        return {**res, **none, "stage": "same_sector"}
    lr = np.log(form[["a", "b"]])
    p = coint(lr.a, lr.b, trend="c", autolag="aic")[1]
    if not p < PMAX:
        return {**res, **none, "p": p, "stage": "correlated"}
    h = np.polyfit(lr.b, lr.a, 1)[0]
    spread = np.log(df.a) - h * np.log(df.b)
    z = (spread - spread.rolling(LB).mean()) / spread.rolling(LB).std()
    if policy == "exclude":
        z[df.gap.astype(int).rolling(LB, min_periods=1).max().astype(bool)] = np.nan
    zt = z.loc[TEST[0]:TEST[1]]
    pos, cur = [], 0
    for v in zt:
        if not np.isnan(v):
            cur = (-1 if v > ENTRY else 1 if v < -ENTRY else 0) if cur == 0 else (0 if abs(v) < EXIT else cur)
        pos.append(cur)
    pos = pd.Series(pos, index=zt.index)
    pnl = pos.shift(1).fillna(0) * spread.loc[zt.index].diff().fillna(0)
    sharpe = pnl.mean() / pnl.std() * np.sqrt(252) if pnl.std() > 0 else np.nan
    return {**res, "stage": "traded", "p": p, "z": zt, "pos": pos, "sharpe": sharpe}


def compare(truth, got):
    row = {"verdict_changed": truth["stage"] != got["stage"] or
           (truth["stage"] == got["stage"] == "traded" and np.sign(truth["sharpe"]) != np.sign(got["sharpe"]))}
    if truth["stage"] == got["stage"] == "traded":
        z = pd.concat([truth["z"], got["z"]], axis=1, keys=["t", "g"]).dropna()
        row.update(max_abs_dz=float((z.t - z.g).abs().max()) if len(z) else np.nan,
                   mean_abs_dz=float((z.t - z.g).abs().mean()) if len(z) else np.nan,
                   z_null_days=int(got["z"].isna().sum() - truth["z"].isna().sum()),
                   position_days_changed=int((truth["pos"].reindex(got["pos"].index) != got["pos"]).sum()))
    return row


def chart(pol, path):
    W, LEFT, RIGHT, TOP, ROW = 820, 140, 60, 92, 20
    panels = [("verdict changes (of the correlated pairs)", "verdict_changes"),
              ("mean |Δz| on traded pairs, test 2024", "mean_abs_dz")]
    H = TOP + len(panels) * (len(RATES) * (len(POLICIES) * ROW + 10) + 46)
    s = [f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" font-family="IBM Plex Sans, Helvetica, '
         'Arial, sans-serif" font-size="12" role="img" aria-label="Gap policies compared">',
         f'<rect width="{W}" height="{H}" fill="#fff"/>',
         f'<text x="0" y="18" font-size="15" font-weight="700" fill="{INK}">Gap-fill policies on injected gaps</text>',
         f'<text x="0" y="38" fill="{MUTED}">Dev universe, correlated pairs, formation 2022–23, test 2024; '
         'difference to the same pairs without gaps</text>']
    x = 0
    for p in POLICIES:
        s.append(f'<rect x="{x}" y="50" width="12" height="12" fill="{COLORS[p]}"/><text x="{x + 18}" y="60" fill="{INK}">{p}</text>')
        x += 110
    y = TOP
    for title, col in panels:
        s.append(f'<text x="0" y="{y - 6}" font-weight="700" fill="{INK}">{title}</text>')
        mx = max([r[col] for r in pol if r[col] == r[col]] + [1e-9])
        for rate in RATES:
            s.append(f'<text x="{LEFT - 10}" y="{y + len(POLICIES) * ROW / 2 + 4}" text-anchor="end" fill="{INK}">'
                     f'{rate:.0%} of days missing</text>')
            for p in POLICIES:
                r = next(r for r in pol if r["rate"] == rate and r["policy"] == p)
                v = r[col] if r[col] == r[col] else 0
                w = (W - LEFT - RIGHT) * v / mx
                s.append(f'<rect x="{LEFT}" y="{y + 2}" width="{w:.1f}" height="{ROW - 4}" fill="{COLORS[p]}"/>')
                s.append(f'<text x="{LEFT + w + 6:.1f}" y="{y + ROW - 6}" fill="{INK}">'
                         f'{v:.0f}' if col == "verdict_changes" else
                         f'<text x="{LEFT + w + 6:.1f}" y="{y + ROW - 6}" fill="{INK}">{v:.3f}')
                s[-1] += "</text>"
                y += ROW
            y += 10
        y += 36
    s.append("</svg>")
    path.write_text("\n".join(s) + "\n")


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--db", default=os.getenv("WAREHOUSE_DB", "/opt/warehouse/pairlake.duckdb"))
    ap.add_argument("--seed", type=int, default=55)
    args = ap.parse_args()
    con = duckdb.connect(args.db, read_only=True)
    OUT.mkdir(exist_ok=True)
    dist, lengths, per_ticker = distribution(con)
    dist_chart(per_ticker, OUT / "distribution.svg")
    dist.round(4).to_csv(OUT / "distribution.csv", index=False)
    lengths.to_csv(OUT / "gap_lengths.csv", index=False)

    prices, pairs = load_truth(con)
    truth = {pid: evaluate(pair_frame(prices, None, *pid.split(":"), "drop"), "drop") for pid in pairs}
    rows = []
    for rate in RATES:
        mask = inject(prices, rate, np.random.default_rng(args.seed))
        for policy in POLICIES:
            per = []
            for pid in pairs:
                got = evaluate(pair_frame(prices, mask, *pid.split(":"), policy), policy)
                per.append({"pair_id": pid, "stage_truth": truth[pid]["stage"], "stage": got["stage"],
                            **compare(truth[pid], got)})
            df = pd.DataFrame(per)
            traded = df[(df.stage_truth == "traded") & (df.stage == "traded")]
            rows.append({"rate": rate, "policy": policy, "pairs": len(df),
                         "traded_truth": int((df.stage_truth == "traded").sum()),
                         "traded": int((df.stage == "traded").sum()),
                         "verdict_changes": int(df.verdict_changed.sum()),
                         "lost_trades": int(((df.stage_truth == "traded") & (df.stage != "traded")).sum()),
                         "new_trades": int(((df.stage_truth != "traded") & (df.stage == "traded")).sum()),
                         "excluded": int((df.stage == "excluded").sum()),
                         "mean_abs_dz": float(traded.mean_abs_dz.mean()) if len(traded) else np.nan,
                         "max_abs_dz": float(traded.max_abs_dz.max()) if len(traded) else np.nan,
                         "z_null_days": int(traded.z_null_days.sum()) if len(traded) else 0,
                         "position_days_changed": int(traded.position_days_changed.sum()) if len(traded) else 0})
    pol = rows
    with open(OUT / "policies.csv", "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(pol[0]), lineterminator="\n")
        w.writeheader()
        w.writerows({k: round(v, 4) if isinstance(v, float) else v for k, v in r.items()} for r in pol)
    chart(pol, OUT / "chart.svg")
    md = ["# Gap distribution + fill policy (#55) — results\n", "## Missing trading days per ticker, 2022-2024\n",
          dist.round(3).to_markdown(index=False), "\n## Logged `missing_days` issues by length (trading days)\n",
          lengths.to_markdown(index=False), f"\n## Policies on injected gaps (seed {args.seed})\n",
          pd.DataFrame(pol).round(4).to_markdown(index=False)]
    (OUT / "summary.md").write_text("\n".join(md) + "\n")
    print("\n".join(md))


if __name__ == "__main__":
    main()
