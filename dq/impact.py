"""#69: DQ issue -> affected pairs -> verdict change, written to meta.dq_issue_impact.

    python -m dq.impact                       # every scenario in config/scenarios.yml
    python -m dq.impact --scenario split      # one scenario
    python -m dq.impact --dry-run             # print, do not write

For each scenario (variant = `before`, baseline_variant = `after`):
  1. issues = failing rows of meta.dq_check_results with a ticker, logged for the `before` variant (where the problem
     is left in) or variant-independent (raw checks, variant_id null); limited to the scenario's `checks` when it
     lists any. The same problem handled in `after` (action fix / quarantine) is that variant's own issue row.
     A rerun of a job over the same window logs the same problem again: only the latest row per problem
     (variant, dataset, check, ticker, date range) counts, so reruns do not multiply the impact.
  2. pairs  = every funnel row (fact_pair_funnel) of either variant whose pair contains the issue's ticker.
  3. window = formation window [formation_start, formation_end] -> stage_affected 'screening';
              else the test window of the default param set (fact_backtest_result) -> 'trading'.
     A pair screened in several formation windows gets one row per window (formation_end), each compared with that
     window's own backtest (the first test period after its formation end).
     overlap_days = NYSE trading days (dim_date) of the issue's date range inside that window; no overlap -> no row.
  4. stage_before / stage_after = stage_reached in variant / baseline ('not_in_universe' when the pair has no funnel
     row there, e.g. FRCB pairs in a survivors-only variant); sharpe_* = default param set.
     verdict_changed = stage differs, or both Sharpe ratios exist and their sign differs.
Rows of a scenario's (variant, baseline) are replaced on every run (idempotent).

The computation (`compute`) only needs a DuckDB connection with the warehouse tables and an `issues` DataFrame, so
the dashboard's mock data (warehouse/mock_data.py) uses the same code.
"""
import argparse
import sys
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))  # noqa: E402
SCENARIOS = ROOT / "config" / "scenarios.yml"
DEFAULT_PARAM = "lb60_in2.0_out0.5"  # docs/contracts/curated.md

IMPACT_COLS = ["issue_id", "variant_id", "baseline_variant_id", "pair_id", "ticker", "overlap_days", "stage_affected",
               "stage_before", "stage_after", "sharpe_before", "sharpe_after", "verdict_changed", "formation_end"]
ISSUE_COLS = ["result_id", "variant_id", "check_name", "ticker", "date_from", "date_to"]
ISSUE_KEY = ["variant_id", "dataset_id", "check_name", "ticker", "date_from", "date_to"]  # one problem


def load_scenarios(path=SCENARIOS):
    import yaml
    return yaml.safe_load(Path(path).read_text())["scenarios"]


def group_scenarios(scenarios):
    """{(before, after): ([scenario ids], checks)}: scenarios sharing a variant pair (ticker + gaps) are one block,
    since meta.dq_issue_impact is keyed by (variant, baseline). An empty `checks` list means all checks."""
    groups = {}
    for sid, sc in scenarios.items():
        ids, checks = groups.setdefault((sc["before"], sc["after"]), ([], set()))
        ids.append(sid)
        if not sc.get("checks"):
            checks.add("*")
        checks.update(sc.get("checks") or ())
    return {k: (ids, () if "*" in checks else tuple(sorted(checks))) for k, (ids, checks) in groups.items()}


def compute(con, issues, before, after, checks=(), param_set_id=DEFAULT_PARAM):
    """Impact rows (DataFrame with IMPACT_COLS) of `issues` on the pairs of variants before/after.

    con     DuckDB connection with dim_date, dim_variant, fact_pair_funnel, fact_backtest_result
    issues  DataFrame with ISSUE_COLS (failing dq_check_results rows)
    """
    iss = issues[ISSUE_COLS].copy()
    iss = iss[iss.ticker.notna() & iss.date_from.notna()]
    iss = iss[iss.variant_id.isna() | (iss.variant_id == before)]
    if checks:
        iss = iss[iss.check_name.isin(list(checks))]
    if iss.empty:
        return pd.DataFrame(columns=IMPACT_COLS)
    iss["date_from"] = pd.to_datetime(iss.date_from).dt.date
    iss["date_to"] = pd.to_datetime(iss.date_to.fillna(iss.date_from)).dt.date
    con.register("iss", iss)
    df = con.execute("""
        WITH v AS (SELECT variant_key, variant_id FROM dim_variant WHERE variant_id IN ($before, $after)),
        funnel AS (
            SELECT v.variant_id, f.pair_id, f.formation_start, d.date AS formation_end, f.stage_reached
            FROM fact_pair_funnel f JOIN v USING (variant_key) JOIN dim_date d ON d.date_key = f.formation_end_key),
        bt AS (
            SELECT v.variant_id, b.pair_id, d.date AS test_start, b.test_end, b.sharpe
            FROM fact_backtest_result b JOIN v USING (variant_key) JOIN dim_date d ON d.date_key = b.test_start_key
            WHERE b.param_set_id = $param),
        pairs AS (   -- one row per pair and formation window, with the windows of either variant
            SELECT pair_id, formation_end, min(formation_start) AS formation_start
            FROM funnel GROUP BY ALL),
        win AS (
            SELECT p.*, (SELECT min(test_start) FROM bt WHERE bt.pair_id = p.pair_id AND bt.test_start > p.formation_end) AS test_start,
                        (SELECT max(test_end)   FROM bt WHERE bt.pair_id = p.pair_id AND bt.test_start = (
                             SELECT min(x.test_start) FROM bt x WHERE x.pair_id = p.pair_id
                                                                  AND x.test_start > p.formation_end)) AS test_end,
                   string_split(p.pair_id, ':') AS tickers
            FROM pairs p),
        hit AS (
            SELECT i.result_id AS issue_id, i.ticker, w.pair_id, w.formation_end,
                   (SELECT count(*) FROM dim_date dd WHERE dd.is_trading_day
                      AND dd.date BETWEEN greatest(i.date_from, w.formation_start) AND least(i.date_to, w.formation_end)) AS f_days,
                   (SELECT count(*) FROM dim_date dd WHERE dd.is_trading_day AND w.test_start IS NOT NULL
                      AND dd.date BETWEEN greatest(i.date_from, w.test_start) AND least(i.date_to, w.test_end)) AS t_days
            FROM iss i JOIN win w ON list_contains(w.tickers, i.ticker))
        SELECT h.issue_id, $before AS variant_id, $after AS baseline_variant_id, h.pair_id, h.ticker, h.formation_end,
               CASE WHEN h.f_days > 0 THEN h.f_days ELSE h.t_days END AS overlap_days,
               CASE WHEN h.f_days > 0 THEN 'screening' ELSE 'trading' END AS stage_affected,
               coalesce(fb.stage_reached, 'not_in_universe') AS stage_before,
               coalesce(fa.stage_reached, 'not_in_universe') AS stage_after,
               bb.sharpe AS sharpe_before, ba.sharpe AS sharpe_after,
               coalesce(fb.stage_reached, 'not_in_universe') <> coalesce(fa.stage_reached, 'not_in_universe')
                 OR coalesce(sign(bb.sharpe) <> sign(ba.sharpe), false) AS verdict_changed
        FROM hit h
        LEFT JOIN funnel fb ON fb.variant_id = $before AND fb.pair_id = h.pair_id AND fb.formation_end = h.formation_end
        LEFT JOIN funnel fa ON fa.variant_id = $after  AND fa.pair_id = h.pair_id AND fa.formation_end = h.formation_end
        -- the window's own backtest: the first test period after its formation end (a later window's backtest
        -- also starts after it)
        LEFT JOIN bt bb ON bb.variant_id = $before AND bb.pair_id = h.pair_id AND bb.test_start = (
            SELECT min(x.test_start) FROM bt x WHERE x.variant_id = $before AND x.pair_id = h.pair_id
                                                 AND x.test_start > h.formation_end)
        LEFT JOIN bt ba ON ba.variant_id = $after  AND ba.pair_id = h.pair_id AND ba.test_start = (
            SELECT min(x.test_start) FROM bt x WHERE x.variant_id = $after  AND x.pair_id = h.pair_id
                                                 AND x.test_start > h.formation_end)
        WHERE h.f_days > 0 OR h.t_days > 0
        ORDER BY h.issue_id, h.pair_id""", {"before": before, "after": after, "param": param_set_id}).df()
    con.unregister("iss")
    return df[IMPACT_COLS]


def latest_per_issue(rows):
    """One row per problem: the latest result (highest result_id) of each ISSUE_KEY. Reruns of a job over the same
    window (a retry, a backfill run twice) log identical failing rows; without this each one is linked to the same
    pairs again and the scenario's impact is counted twice. Null variant_id (raw checks) groups as one value."""
    if rows.empty:
        return rows.reindex(columns=ISSUE_COLS)
    return (rows.sort_values("result_id").drop_duplicates(ISSUE_KEY, keep="last")
            .sort_values("result_id")[ISSUE_COLS].reset_index(drop=True))


def fetch_issues(meta_log):
    cols = ISSUE_COLS + ["dataset_id"]
    with meta_log.connect().cursor() as cur:
        cur.execute(f"""SELECT {', '.join(cols)} FROM meta.dq_check_results
                        WHERE NOT passed AND ticker IS NOT NULL""")
        return latest_per_issue(pd.DataFrame(cur.fetchall(), columns=cols))


def write(meta_log, df, before, after, run_id):
    from psycopg2.extras import execute_values
    with meta_log.connect().cursor() as cur:
        # meta databases created before formation_end existed (warehouse/meta_ddl.sql adds it too)
        cur.execute("ALTER TABLE meta.dq_issue_impact ADD COLUMN IF NOT EXISTS formation_end DATE")
        cur.execute("DELETE FROM meta.dq_issue_impact WHERE variant_id = %s AND baseline_variant_id = %s",
                    (before, after))
        if len(df):
            rows = [tuple(None if pd.isna(v) else (v.item() if hasattr(v, "item") else v) for v in r) + (run_id,)
                    for r in df[IMPACT_COLS].itertuples(index=False)]
            execute_values(cur, f"INSERT INTO meta.dq_issue_impact ({', '.join(IMPACT_COLS)}, run_id) VALUES %s", rows)
    return len(df)


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--scenario", help="one scenario id from config/scenarios.yml (default: all)")
    p.add_argument("--db", help="DuckDB warehouse file (default: warehouse.common.db_path())")
    p.add_argument("--run-id", help="Airflow run id <dag_id>.<task_id>.<ds>.<try>")
    p.add_argument("--dry-run", action="store_true", help="print the impact rows, write nothing")
    args = p.parse_args(argv)

    import duckdb
    from dq import meta_log
    from warehouse.common import db_path

    scenarios = load_scenarios()
    if args.scenario:
        scenarios = {args.scenario: scenarios[args.scenario]}
    run_id = None if args.dry_run else meta_log.log_run_start("dq_impact", run_id=args.run_id)
    try:
        con = duckdb.connect(args.db or db_path(), read_only=True)
        issues = fetch_issues(meta_log)
        total = 0
        for (before, after), (ids, checks) in group_scenarios(scenarios).items():
            df = compute(con, issues, before, after, checks)
            changed = int(df.verdict_changed.sum()) if len(df) else 0
            print(f"[impact] {'+'.join(ids):<20} {before} -> {after}: {len(df)} rows, {changed} verdict changes")
            if args.dry_run:
                print(df.to_string(index=False) if len(df) else "  (none)")
            else:
                total += write(meta_log, df, before, after, run_id)
        if run_id:
            meta_log.log_run_end(run_id, rows_in=len(issues), rows_out=total, rows_quarantined=0)
        return 0
    except BaseException as e:
        if run_id:
            meta_log.log_run_end(run_id, status="failed", error=repr(e))
        raise


if __name__ == "__main__":
    sys.exit(main())
