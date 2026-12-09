"""#72 what-if: the 2024 NVDA / AVGO splits on a pair that *had* been traded.

    python experiments/scenarios/stock_split/whatif.py [--db /opt/warehouse/pairlake.duckdb]

No pair with NVDA or AVGO passes the formation gates in 2022-23 (AMD:NVDA is correlated, 0.81, but not cointegrated,
p = 0.16), so the two 10:1 splits of the test year never reach a trade in the real run. This script forces the pairs
AMD:NVDA and AMD:AVGO through the signal rule anyway, with the same rule as spark_jobs/pair_signals.py
(spread = log a - h log b, h = OLS on the formation window, 60-day rolling z, enter |z| > 2, exit |z| < 0.5), once on
unadjusted prices (yf_raw_survivors) and once on split-adjusted prices (yf_splitadj_survivors), and prints what the
split day does. Writes results/whatif.csv. A simplified daily P&L (position x spread change) is reported for
comparison only; the real backtest is spark_jobs/pair_backtest.py.
"""
import argparse
import os
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd

OUT = Path(__file__).resolve().parent / "results"
PAIRS = [("AMD", "NVDA", "2024-06-10"), ("AMD", "AVGO", "2024-07-15")]
VARIANTS = ("yf_raw_survivors", "yf_splitadj_survivors")
FORMATION, TEST = ("2022-01-03", "2023-12-29"), ("2024-01-02", "2024-12-31")
LOOKBACK, ENTRY, EXIT = 60, 2.0, 0.5


def prices(con, variant, tickers):
    df = con.execute("""
        SELECT d.date AS trade_date, p.source_ticker AS ticker, p.adj_close
        FROM fact_daily_price p JOIN dim_variant v USING (variant_key) JOIN dim_date d USING (date_key)
        WHERE v.variant_id = ? AND p.source_ticker IN (?, ?) AND d.date BETWEEN ? AND ?""",
                     [variant, *tickers, FORMATION[0], TEST[1]]).df()
    df["trade_date"] = pd.to_datetime(df.trade_date)
    return df.pivot(index="trade_date", columns="ticker", values="adj_close").dropna().sort_index()


def signals(px, a, b):
    form = px.loc[:pd.Timestamp(FORMATION[1])]
    h = np.polyfit(np.log(form[b]), np.log(form[a]), 1)[0]
    spread = np.log(px[a]) - h * np.log(px[b])
    mean, std = spread.rolling(LOOKBACK).mean(), spread.rolling(LOOKBACK).std()
    z = (spread - mean) / std
    test = z.loc[pd.Timestamp(TEST[0]):]
    pos, cur = [], 0
    for v in test:
        if cur == 0 and v > ENTRY:
            cur = -1
        elif cur == 0 and v < -ENTRY:
            cur = 1
        elif cur != 0 and abs(v) < EXIT:
            cur = 0
        pos.append(cur)
    out = pd.DataFrame({"spread": spread.loc[test.index], "z": test, "position": pos}, index=test.index)
    out["pnl"] = out.position.shift(1).fillna(0) * out.spread.diff().fillna(0)
    return h, out


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--db", default=os.getenv("WAREHOUSE_DB", "/opt/warehouse/pairlake.duckdb"))
    args = ap.parse_args()
    con = duckdb.connect(args.db, read_only=True)
    rows = []
    for a, b, day in PAIRS:
        for v in VARIANTS:
            h, s = signals(prices(con, v, (a, b)), a, b)
            d = pd.Timestamp(day)
            sharpe = s.pnl.mean() / s.pnl.std() * np.sqrt(252) if s.pnl.std() > 0 else float("nan")
            after = s.loc[d:]
            rows.append({"pair_id": f"{a}:{b}", "variant_id": v, "split_day": day, "hedge_ratio": round(h, 3),
                         "z_day_before": round(float(s.z.shift(1).loc[d]), 2), "z_split_day": round(float(s.z.loc[d]), 2),
                         "max_abs_z_after_split": round(float(after.z.abs().max()), 2),
                         "days_abs_z_gt_entry_after": int((after.z.abs() > ENTRY).sum()),
                         "entries_2024": int(((s.position != 0) & (s.position.shift(1).fillna(0) == 0)).sum()),
                         "pnl_split_day": round(float(s.pnl.loc[d]), 4),
                         "sharpe_2024_simplified": round(float(sharpe), 3)})
    df = pd.DataFrame(rows)
    OUT.mkdir(exist_ok=True)
    df.to_csv(OUT / "whatif.csv", index=False)
    print(df.to_string(index=False))


if __name__ == "__main__":
    main()
