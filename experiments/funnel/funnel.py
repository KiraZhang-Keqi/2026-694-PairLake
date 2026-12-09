"""#41 pair-count funnel per variant, #68 list of verdict-flipping pairs, from the warehouse.

    python experiments/funnel/funnel.py [--db /opt/warehouse/pairlake.duckdb]

Funnel per variant and formation window: all possible pairs of the dev-universe tickers with prices in the window
-> same-sector pairs (screened; fact_pair_funnel) -> correlated -> cointegrated -> traded.
Writes experiments/funnel/results/{counts.csv, chart.svg} and experiments/variants/verdict_flips.csv
(one row per pair whose last stage differs between any two variants, with its stage in every variant).
"""
import argparse
import os
from pathlib import Path

import duckdb

HERE = Path(__file__).resolve().parent
OUT = HERE / "results"
FLIPS = HERE.parent / "variants" / "verdict_flips.csv"
METRICS = HERE.parent / "variants" / "metrics_by_variant.csv"
DEFAULT_PARAMS = "lb60_in2.0_out0.5"   # production default parameter set
DEV = HERE.parents[1] / "config" / "universe_dev.csv"   # the universe the pair jobs screen
STAGES = ("possible", "same_sector", "correlated", "cointegrated", "traded")
LABELS = {"possible": "all pairs", "same_sector": "same sector", "correlated": "corr ≥ 0.8",
          "cointegrated": "coint p &lt; 0.05", "traded": "traded"}
INK, MUTED, BAR = "#121212", "#6f6e68", "#1b365d"


def counts(con):
    con.execute(f"CREATE OR REPLACE TEMP TABLE dev AS SELECT DISTINCT ticker FROM read_csv_auto('{DEV}')")
    return con.execute("""
        WITH f AS (SELECT v.variant_id, f.formation_start, d.date AS formation_end, f.stage_reached
                   FROM fact_pair_funnel f JOIN dim_variant v USING (variant_key)
                   JOIN dim_date d ON d.date_key = f.formation_end_key),
             w AS (SELECT DISTINCT variant_id, formation_start, formation_end FROM f),
             t AS (SELECT w.variant_id, w.formation_start, w.formation_end, count(DISTINCT p.source_ticker) AS tickers
                   FROM w JOIN dim_variant v USING (variant_id)
                   JOIN fact_daily_price p ON p.variant_key = v.variant_key
                   JOIN dim_date d ON d.date_key = p.date_key AND d.date BETWEEN w.formation_start AND w.formation_end
                   WHERE p.source_ticker IN (SELECT ticker FROM dev)
                   GROUP BY ALL)
        SELECT f.variant_id, f.formation_start, f.formation_end, any_value(t.tickers) AS tickers,
               any_value(t.tickers) * (any_value(t.tickers) - 1) // 2 AS possible,
               count(*) AS same_sector,
               count(*) FILTER (WHERE stage_reached IN ('correlated', 'cointegrated', 'traded')) AS correlated,
               count(*) FILTER (WHERE stage_reached IN ('cointegrated', 'traded')) AS cointegrated,
               count(*) FILTER (WHERE stage_reached = 'traded') AS traded
        FROM f JOIN t USING (variant_id, formation_start, formation_end)
        GROUP BY ALL ORDER BY f.formation_end, f.variant_id""").df()


def flips(con):
    return con.execute("""
        PIVOT (SELECT pair_id, formation_end, variant_id, stage_reached FROM summary_variant_compare)
        ON variant_id USING any_value(stage_reached) GROUP BY pair_id, formation_end""").df().pipe(
        lambda df: df[df.drop(columns=["pair_id", "formation_end"]).fillna("not_in_universe").nunique(axis=1) > 1]
        .fillna("not_in_universe").sort_values(["formation_end", "pair_id"]))


def chart(df, path):
    """One horizontal funnel per variant (log scale), latest formation window."""
    df = df[df.formation_end == df.formation_end.max()]
    W, LEFT, TOP, ROW, PANEL = 860, 300, 64, 18, 5 * 18 + 34
    H = TOP + len(df) * PANEL + 10
    import math
    mx = math.log10(df.possible.max())
    s = [f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" font-family="IBM Plex Sans, Helvetica, '
         'Arial, sans-serif" font-size="12" role="img" aria-label="Pair funnel per variant">',
         f'<rect width="{W}" height="{H}" fill="#fff"/>',
         f'<text x="0" y="18" font-size="15" font-weight="700" fill="{INK}">Pair funnel per data variant</text>',
         f'<text x="0" y="38" fill="{MUTED}">Formation {str(df.formation_start.min())[:10]} → {str(df.formation_end.max())[:10]}, '
         'dev universe; bar length on a log scale</text>']
    for i, r in enumerate(df.itertuples()):
        y0 = TOP + i * PANEL
        s.append(f'<text x="0" y="{y0 + 12}" font-weight="700" fill="{INK}">{r.variant_id}</text>')
        s.append(f'<text x="0" y="{y0 + 28}" fill="{MUTED}">{r.tickers} tickers</text>')
        for j, st in enumerate(STAGES):
            n = getattr(r, st)
            w = (W - LEFT - 70) * (math.log10(n) / mx if n > 0 else 0)
            y = y0 + j * ROW
            s.append(f'<text x="{LEFT - 8}" y="{y + 12}" text-anchor="end" fill="{MUTED}">{LABELS[st]}</text>')
            s.append(f'<rect x="{LEFT}" y="{y + 2}" width="{w:.1f}" height="{ROW - 4}" fill="{BAR}" '
                     f'opacity="{1 - 0.12 * j:.2f}"/>')
            s.append(f'<text x="{LEFT + w + 6:.1f}" y="{y + 12}" fill="{INK}">{n:,}</text>')
    s.append("</svg>")
    path.write_text("\n".join(s) + "\n")


def metrics(con):
    """Per-variant backtest metrics for every parameter set: aggregates over traded pairs, not a ranking."""
    return con.execute("""
        SELECT v.variant_id, d.date AS test_start, b.param_set_id, b.lookback, b.entry_z, b.exit_z,
               count(*) AS pairs,
               sum(b.n_trades)::BIGINT AS trades,
               round(avg(b.total_return), 4) AS mean_total_return,
               round(median(b.total_return), 4) AS median_total_return,
               round(avg(b.sharpe), 3) AS mean_sharpe,
               round(median(b.sharpe), 3) AS median_sharpe,
               round(avg((b.total_return > 0)::INT), 3) AS share_profitable,
               round(avg(b.max_drawdown), 4) AS mean_max_drawdown,
               round(min(b.worst_day), 4) AS worst_day
        FROM fact_backtest_result b JOIN dim_variant v USING (variant_key)
        JOIN dim_date d ON d.date_key = b.test_start_key
        GROUP BY ALL ORDER BY test_start, param_set_id, variant_id""").df()


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--db", default=os.getenv("WAREHOUSE_DB", "/opt/warehouse/pairlake.duckdb"))
    args = ap.parse_args()
    con = duckdb.connect(args.db, read_only=True)
    OUT.mkdir(parents=True, exist_ok=True)
    c = counts(con)
    c.to_csv(OUT / "counts.csv", index=False)
    chart(c, OUT / "chart.svg")
    fl = flips(con)
    FLIPS.parent.mkdir(parents=True, exist_ok=True)
    fl.to_csv(FLIPS, index=False)
    m = metrics(con)
    m.to_csv(METRICS, index=False, lineterminator="\n")
    print(c.to_string(index=False))
    print(f"\n{len(fl)} pairs change verdict between variants -> {FLIPS}")
    print(f"{len(m)} variant x parameter-set rows -> {METRICS}")
    print(m[m.param_set_id == DEFAULT_PARAMS].to_string(index=False))


if __name__ == "__main__":
    main()
