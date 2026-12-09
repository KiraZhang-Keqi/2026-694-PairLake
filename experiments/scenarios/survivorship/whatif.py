"""#53 what-if: a pair formed on 2022 and traded through the 2023 bank failures.

    python experiments/scenarios/survivorship/whatif.py [--db /opt/warehouse/pairlake.duckdb]

The real run forms pairs on 2022-01-03 .. 2023-12-29, so SIVB (delisted 2023-03-09), SBNY (2023-03-10) and FRCB
(2023-04-28) fail *inside* the formation window: they only reach screening, and no backtest crosses a delist date.
This script moves the formation window to 2022 and the test window to 2023, the question a researcher asked in
January 2023: for every same-sector pair with a later-delisted bank it computes, on the point-in-time variant
(tiingo_clean_pit: the only source with all three banks), the 2022 return correlation and Engle-Granger p-value and
runs the signal rule of spark_jobs/pair_signals.py (60-day z, enter |z| > 2, exit |z| < 0.5) through 2023. A position
still open at the delist date is closed at the last price. In a survivors-only universe none of these pairs exists.
Writes results/whatif.csv; P&L is simplified (position x spread change), for comparison only.
"""
import argparse
import os
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd
from statsmodels.tsa.stattools import coint

OUT = Path(__file__).resolve().parent / "results"
VARIANT = "tiingo_clean_pit"
BANKS = ("SIVB", "SBNY", "FRCB")
FORMATION, TEST = ("2022-01-03", "2022-12-30"), ("2023-01-03", "2023-12-29")
LOOKBACK, ENTRY, EXIT = 60, 2.0, 0.5


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--db", default=os.getenv("WAREHOUSE_DB", "/opt/warehouse/pairlake.duckdb"))
    args = ap.parse_args()
    con = duckdb.connect(args.db, read_only=True)
    peers = con.execute("""
        SELECT DISTINCT split_part(pair_id, ':', 1) AS a, split_part(pair_id, ':', 2) AS b
        FROM summary_variant_compare WHERE variant_id = ? AND (list_has_any(string_split(pair_id, ':'), ?))""",
                        [VARIANT, list(BANKS)]).fetchall()
    tickers = sorted({t for p in peers for t in p})
    px = con.execute(f"""
        SELECT d.date AS trade_date, p.source_ticker AS ticker, p.adj_close
        FROM fact_daily_price p JOIN dim_variant v USING (variant_key) JOIN dim_date d USING (date_key)
        WHERE v.variant_id = ? AND p.source_ticker IN ({",".join("?" * len(tickers))}) AND NOT p.is_filled""",
                     [VARIANT, *tickers]).df()
    px["trade_date"] = pd.to_datetime(px.trade_date)
    px = px.pivot(index="trade_date", columns="ticker", values="adj_close").sort_index()
    f0, f1, t0, t1 = map(pd.Timestamp, (*FORMATION, *TEST))
    rows = []
    for a, b in peers:
        pair = px[[a, b]].dropna()
        form = pair.loc[f0:f1]
        lr = np.log(form).diff().dropna()
        corr = lr[a].corr(lr[b])
        p = coint(np.log(form[a]), np.log(form[b]))[1]
        h = np.polyfit(np.log(form[b]), np.log(form[a]), 1)[0]
        spread = np.log(pair[a]) - h * np.log(pair[b])
        z = (spread - spread.rolling(LOOKBACK).mean()) / spread.rolling(LOOKBACK).std()
        test = z.loc[t0:t1]
        pos, cur = [], 0
        for v in test:
            cur = (-1 if v > ENTRY else 1 if v < -ENTRY else 0) if cur == 0 else (0 if abs(v) < EXIT else cur)
            pos.append(cur)
        s = pd.DataFrame({"spread": spread.loc[test.index], "z": test, "position": pos})
        s["pnl"] = s.position.shift(1).fillna(0) * s.spread.diff().fillna(0)
        bank = a if a in BANKS else b
        last = s.index.max()
        rows.append({"pair_id": f"{a}:{b}", "bank": bank, "corr_2022": round(corr, 3), "coint_p_2022": round(p, 4),
                     "passes_gates_2022": bool(corr >= 0.8 and p < 0.05), "last_day": last.date(),
                     "test_days": len(s), "entries": int(((s.position != 0) & (s.position.shift(1).fillna(0) == 0)).sum()),
                     "open_at_delist": int(s.position.iloc[-1]) if len(s) else 0,
                     "max_abs_z": round(float(s.z.abs().max()), 2) if len(s) else None,
                     "pnl_total": round(float(s.pnl.sum()), 4), "pnl_last_20d": round(float(s.pnl.tail(20).sum()), 4),
                     "worst_day": round(float(s.pnl.min()), 4) if len(s) else None})
    df = pd.DataFrame(rows).sort_values(["passes_gates_2022", "corr_2022"], ascending=False)
    OUT.mkdir(exist_ok=True)
    df.to_csv(OUT / "whatif.csv", index=False)
    print(df.to_string(index=False))


if __name__ == "__main__":
    main()
