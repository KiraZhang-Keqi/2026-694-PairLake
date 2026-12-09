"""Before/after evidence for one platform-value scenario (#53, #72, #73, #76), read from the DuckDB warehouse.

    python experiments/scenarios/report.py split [--db /opt/warehouse/pairlake.duckdb] [--out DIR]

The scenario (before / after variant, checks, focus pairs) comes from config/scenarios.yml, so the report compares
exactly what the dashboard's Impact analysis page compares. Writes to experiments/scenarios/<folder>/results/:

    funnel.csv     pairs per stage, traded-pair Sharpe / return / trades, before vs. after (same pairs, same params)
    changes.csv    every pair whose verdict changes: different last stage, or traded in both with a Sharpe sign flip
    detection.csv  the scenario's checks in meta_dq_check_results: one row per (variant, check, severity, action)
    impact.csv     meta_dq_issue_impact rows for this before/after pair of variants, per check
    chart.svg      pairs passing each gate before vs. after + verdict changes by transition (standard library only)
    summary.md     the tables above as Markdown, for the scenario README

Default parameter set (lb60_in2.0_out0.5) and the latest formation window, as on the dashboard.
"""
import argparse
import csv
import math
import os
from pathlib import Path

import duckdb
import yaml

ROOT = Path(__file__).resolve().parents[2]
FOLDERS = {"split": "stock_split", "source": "source_disagreement", "survivorship": "survivorship",
           "hero": "profitable_before_cleaning", "gaps": "missing_days_corrupted_data", "ticker": "ticker_change"}
STAGES = ("same_sector", "correlated", "cointegrated", "traded")
INK, MUTED, BEFORE, AFTER = "#121212", "#6f6e68", "#b5452a", "#1b365d"


def load_scenario(sid):
    cfg = yaml.safe_load(open(ROOT / "config" / "scenarios.yml"))["scenarios"]
    if sid not in cfg:
        raise SystemExit(f"unknown scenario {sid!r}; one of {', '.join(cfg)}")
    return cfg[sid]


def rows(con, sql, params=()):
    cur = con.execute(sql, list(params))
    cols = [d[0] for d in cur.description]
    return [dict(zip(cols, r)) for r in cur.fetchall()]


def funnel(con, variants, window):
    out = []
    for v in variants:
        r = rows(con, """
            SELECT count(*) AS screened,
                   count(*) FILTER (WHERE stage_rank >= 2) AS correlated,
                   count(*) FILTER (WHERE stage_rank >= 3) AS cointegrated,
                   count(*) FILTER (WHERE stage_reached = 'traded') AS traded,
                   avg(sharpe) FILTER (WHERE stage_reached = 'traded') AS avg_sharpe,
                   median(total_return) FILTER (WHERE stage_reached = 'traded') AS median_return,
                   sum(n_trades) FILTER (WHERE stage_reached = 'traded') AS trades
            FROM summary_variant_compare WHERE variant_id = ? AND formation_end = ?""", (v, window))[0]
        out.append({"variant_id": v, **r})
    return out


def changes(con, before, after, window):
    return rows(con, """
        WITH b AS (SELECT * FROM summary_variant_compare WHERE variant_id = ? AND formation_end = ?),
             a AS (SELECT * FROM summary_variant_compare WHERE variant_id = ? AND formation_end = ?)
        SELECT coalesce(b.pair_id, a.pair_id) AS pair_id,
               coalesce(b.stage_reached, 'not in universe') AS stage_before,
               coalesce(a.stage_reached, 'not in universe') AS stage_after,
               b.reject_reason AS reason_before, a.reject_reason AS reason_after,
               round(b.corr, 3) AS corr_before, round(a.corr, 3) AS corr_after,
               round(b.coint_pvalue, 4) AS pvalue_before, round(a.coint_pvalue, 4) AS pvalue_after,
               round(b.sharpe, 3) AS sharpe_before, round(a.sharpe, 3) AS sharpe_after,
               b.n_trades AS trades_before, a.n_trades AS trades_after,
               round(b.total_return, 4) AS return_before, round(a.total_return, 4) AS return_after
        FROM b FULL OUTER JOIN a USING (pair_id)
        WHERE b.stage_reached IS DISTINCT FROM a.stage_reached
           OR (b.stage_reached = 'traded' AND a.stage_reached = 'traded' AND sign(b.sharpe) <> sign(a.sharpe))
        ORDER BY (coalesce(b.stage_reached, '') = 'traded' OR coalesce(a.stage_reached, '') = 'traded') DESC,
                 pair_id""", (before, window, after, window))


def detection(con, variants, checks):
    if not checks:
        return []
    # A problem is (variant, check, ticker, date range); reruns log it again, so count each problem once.
    return rows(con, f"""
        WITH latest AS (
            SELECT * FROM meta_dq_check_results
            WHERE check_name IN ({",".join("?" * len(checks))}) AND variant_id IN ({",".join("?" * len(variants))})
            QUALIFY row_number() OVER (PARTITION BY variant_id, dataset_id, check_name, passed, ticker, date_from, date_to
                                       ORDER BY result_id DESC) = 1)
        SELECT variant_id, check_name, severity, action,
               count(*) FILTER (WHERE NOT passed) AS issues,
               count(DISTINCT ticker) FILTER (WHERE NOT passed) AS tickers,
               coalesce(sum(rows_failed) FILTER (WHERE NOT passed), 0) AS rows_failed,
               count(*) FILTER (WHERE passed) AS passed_runs,
               max(result_id) FILTER (WHERE NOT passed) AS example_result_id
        FROM latest GROUP BY ALL ORDER BY check_name, variant_id, severity, action""", (*checks, *variants))


def impact(con, before, after):
    return rows(con, """
        SELECT check_name, severity, action, count(DISTINCT issue_id) AS issues, count(*) AS impact_rows,
               count(DISTINCT pair_id) AS pairs_touched,
               count(DISTINCT pair_id) FILTER (WHERE verdict_changed) AS verdict_changed
        FROM summary_issue_impact WHERE variant_id = ? AND baseline_variant_id = ?
        GROUP BY ALL ORDER BY pairs_touched DESC""", (before, after))


def impact_for(con, before, after, pair_ids):
    if not pair_ids:
        return {}
    got = rows(con, f"""
        SELECT pair_id, string_agg(DISTINCT check_name || ' ' || ticker || ' ' || CAST(date_from AS VARCHAR), '; ') AS issues
        FROM summary_issue_impact WHERE variant_id = ? AND baseline_variant_id = ?
          AND pair_id IN ({",".join("?" * len(pair_ids))}) GROUP BY pair_id""", (before, after, *pair_ids))
    return {r["pair_id"]: r["issues"] for r in got}


def write_csv(path, data):
    if not data:
        path.write_text("")
        return
    with open(path, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(data[0]), lineterminator="\n")
        w.writeheader()
        w.writerows(data)


def fmt(x, d=2):
    if x is None or (isinstance(x, float) and math.isnan(x)):
        return "–"
    return f"{x:.{d}f}" if isinstance(x, float) else str(x)


def md_table(data, cols=None):
    if not data:
        return "_none_\n"
    cols = cols or list(data[0])
    out = ["| " + " | ".join(cols) + " |", "|" + "---|" * len(cols)]
    out += ["| " + " | ".join(fmt(r[c]) for c in cols) + " |" for r in data]
    return "\n".join(out) + "\n"


def chart(path, title, before, after, fn, ch):
    """Two panels: pairs passing each gate (before vs. after) and the verdict changes by transition."""
    trans = {}
    for r in ch:
        k = f'{r["stage_before"]} \u2192 {r["stage_after"]}' if r["stage_before"] != r["stage_after"] \
            else "traded, Sharpe sign flips"
        trans[k] = trans.get(k, 0) + 1
    trans = sorted(trans.items(), key=lambda kv: -kv[1])
    gates = [("correlated", "pass correlation"), ("cointegrated", "pass cointegration"), ("traded", "traded")]
    W, LEFT, RIGHT, ROW = 860, 230, 70, 22
    top1 = 92
    h1 = len(gates) * (2 * ROW + 10)
    top2 = top1 + h1 + 54
    H = top2 + max(1, len(trans)) * ROW + 24
    pw = W - LEFT - RIGHT
    s = [f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" font-family="IBM Plex Sans, Helvetica, '
         f'Arial, sans-serif" font-size="12" role="img" aria-label="{title}">',
         f'<rect width="{W}" height="{H}" fill="#fff"/>',
         f'<text x="0" y="18" font-size="15" font-weight="700" fill="{INK}">{title}</text>',
         f'<text x="0" y="38" fill="{MUTED}">Same code, gates and parameters; only the data variant differs '
         f'(formation 2022\u201323, test 2024)</text>',
         f'<rect x="0" y="50" width="12" height="12" fill="{BEFORE}"/><text x="18" y="60" fill="{INK}">{before} (before)</text>',
         f'<rect x="300" y="50" width="12" height="12" fill="{AFTER}"/><text x="318" y="60" fill="{INK}">{after} (after)</text>',
         f'<text x="0" y="{top1 - 8}" font-weight="700" fill="{INK}">Pairs passing each gate</text>']
    mx = max([max(f[g] or 0 for f in fn) for g, _ in gates] + [1])
    for i, (g, label) in enumerate(gates):
        y = top1 + i * (2 * ROW + 10)
        s.append(f'<text x="{LEFT - 8}" y="{y + ROW + 4}" text-anchor="end" fill="{INK}">{label}</text>')
        for j, (f, col) in enumerate(((fn[0], BEFORE), (fn[1], AFTER))):
            n = f[g] or 0
            w = pw * n / mx
            yy = y + j * ROW + 2
            s.append(f'<rect x="{LEFT}" y="{yy}" width="{w:.1f}" height="{ROW - 4}" fill="{col}"/>')
            s.append(f'<text x="{LEFT + w + 6:.1f}" y="{yy + ROW - 8}" fill="{INK}">{n}</text>')
    s.append(f'<text x="0" y="{top2 - 8}" font-weight="700" fill="{INK}">Verdict changes: {len(ch)} pairs, by '
             f'stage reached (before \u2192 after)</text>')
    mt = max([n for _, n in trans] + [1])
    for i, (k, n) in enumerate(trans):
        y = top2 + i * ROW
        w = pw * n / mt
        s.append(f'<text x="{LEFT - 8}" y="{y + ROW - 8}" text-anchor="end" fill="{INK}">{k}</text>')
        s.append(f'<rect x="{LEFT}" y="{y + 2}" width="{w:.1f}" height="{ROW - 4}" fill="{MUTED}"/>')
        s.append(f'<text x="{LEFT + w + 6:.1f}" y="{y + ROW - 8}" fill="{INK}">{n}</text>')
    if not trans:
        s.append(f'<text x="{LEFT}" y="{top2 + 14}" fill="{MUTED}">No pair changes verdict.</text>')
    s.append("</svg>")
    path.write_text("\n".join(s) + "\n")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("scenario")
    ap.add_argument("--db", default=os.getenv("WAREHOUSE_DB", "/opt/warehouse/pairlake.duckdb"))
    ap.add_argument("--out")
    ap.add_argument("--window", help="formation_end (default: latest)")
    args = ap.parse_args()
    sc = load_scenario(args.scenario)
    before, after, checks = sc["before"], sc["after"], list(sc.get("checks") or [])
    out = Path(args.out) if args.out else ROOT / "experiments" / "scenarios" / FOLDERS.get(args.scenario, args.scenario) / "results"
    out.mkdir(parents=True, exist_ok=True)

    con = duckdb.connect(args.db, read_only=True)
    window = args.window or con.execute(
        "SELECT max(formation_end) FROM summary_variant_compare WHERE variant_id IN (?, ?)", [before, after]).fetchone()[0]
    fw = rows(con, "SELECT min(formation_start) AS s, min(test_start) AS ts, max(test_end) AS te FROM summary_variant_compare "
                   "WHERE variant_id IN (?, ?) AND formation_end = ?", (before, after, window))[0]
    fn = funnel(con, (before, after), window)
    ch = changes(con, before, after, window)
    links = impact_for(con, before, after, [r["pair_id"] for r in ch])
    for r in ch:
        r["linked_issues"] = links.get(r["pair_id"])
    imp = impact(con, before, after)
    # a scenario without its own check list (hero: every fix at once) shows every check its impact rows link
    det = detection(con, (before, after), checks or sorted({r["check_name"] for r in imp}))
    focus = [r for r in rows(con, """
        SELECT variant_id, pair_id, stage_reached, reject_reason, round(corr, 3) AS corr, round(coint_pvalue, 4) AS pvalue,
               round(sharpe, 3) AS sharpe, n_trades, round(total_return, 4) AS total_return, round(worst_day, 4) AS worst_day
        FROM summary_variant_compare WHERE variant_id IN (?, ?) AND formation_end = ? AND list_contains(?, pair_id)
        ORDER BY pair_id, variant_id = ? DESC""", (before, after, window, list(sc.get("focus_pairs") or []), before))]

    write_csv(out / "funnel.csv", fn)
    write_csv(out / "changes.csv", ch)
    write_csv(out / "detection.csv", det)
    write_csv(out / "impact.csv", imp)
    chart(out / "chart.svg", sc["title"], before, after, fn, ch)

    traded_flips = [r for r in ch if "traded" in (r["stage_before"], r["stage_after"])]
    gained = sum(r["stage_after"] == "traded" and r["stage_before"] != "traded" for r in ch)
    lost = sum(r["stage_before"] == "traded" and r["stage_after"] != "traded" for r in ch)
    sign = sum(r["stage_before"] == r["stage_after"] == "traded" for r in ch)
    md = [f"# {sc['title']} — results\n",
          f"Generated by `python experiments/scenarios/report.py {args.scenario}` from the warehouse. "
          f"Before = `{before}`, after = `{after}`; formation {fw['s']} → {window}, test {fw['ts']} → {fw['te']}; "
          "default parameters `lb60_in2.0_out0.5`; same code, gates and pairs in both.\n",
          "## Before / after\n",
          md_table([{"": k, before: fmt(fn[0][k], 3 if k == "avg_sharpe" else 4 if k == "median_return" else 2),
                     after: fmt(fn[1][k], 3 if k == "avg_sharpe" else 4 if k == "median_return" else 2)}
                    for k in ("screened", "correlated", "cointegrated", "traded", "avg_sharpe", "median_return", "trades")]),
          f"\n**Verdict changes: {len(ch)} pairs** reach a different stage (or flip Sharpe sign) — "
          f"{gained} traded only after, {lost} traded only before, {sign} traded in both with the Sharpe sign flipped.\n",
          "## Pairs that change verdict and involve a trade\n",
          md_table(traded_flips, ["pair_id", "stage_before", "stage_after", "reason_before", "reason_after",
                                  "sharpe_before", "sharpe_after", "linked_issues"]),
          "\n## Focus pairs\n", md_table(focus),
          "\n## Detection (`meta.dq_check_results`, each problem counted once)\n", md_table(det),
          f"\n## Impact (`meta.dq_issue_impact`, variant `{before}` vs. baseline `{after}`)\n", md_table(imp),
          f"\nAll {len(ch)} verdict changes: `changes.csv`. Chart: `chart.svg`.\n"]
    (out / "summary.md").write_text("\n".join(md))
    print(f"{args.scenario}: {len(ch)} verdict changes, {len(traded_flips)} involve a trade -> {out}")


if __name__ == "__main__":
    main()
