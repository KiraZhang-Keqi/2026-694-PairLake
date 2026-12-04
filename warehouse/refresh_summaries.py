"""#46: rebuild the dashboard summary tables (warehouse/summaries.sql); last task of the DAG.

    python warehouse/refresh_summaries.py              # snapshot meta.* from PostgreSQL, then rebuild
    python warehouse/refresh_summaries.py --bench      # also time the dashboard queries: facts vs. summaries
    python warehouse/refresh_summaries.py --no-meta --db demo.duckdb   # meta_* tables already in the file (mock)

Steps (one transaction):
  1. copy meta.pipeline_runs, meta.dq_check_results, meta.dq_issue_impact, meta.data_variants into DuckDB as
     meta_<table> (the dashboard never joins across two databases; the issue inspector still reads runs live)
  2. config/scenarios.yml -> summary_scenarios (preset buttons on the before/after page)
  3. summaries.sql
  4. summary_refresh: one row with the refresh time, source and (with --bench) the timings
Also creates views meta.<table> over meta_<table>, so the dashboard's meta queries run unchanged on this file.
"""
import argparse
import datetime as dt
import json
import sys
import time
import traceback
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # noqa: E402 (no PYTHONPATH)
from warehouse.common import ROOT, apply_ddl, connect, db_path

SUMMARIES = ROOT / "warehouse" / "summaries.sql"
META_TABLES = ["data_variants", "pipeline_runs", "dq_check_results", "dq_issue_impact"]
SUMMARY_TABLES = ["summary_variant_compare", "summary_issue_impact", "summary_issue_list", "summary_pair_audit",
                  "summary_dq_daily", "summary_pair_zscore", "summary_scenarios"]

# The same question asked twice: once the way the page would without summaries, once from the summary table.
BENCH = {
    "before/after funnel + flips": (
        """WITH f AS (SELECT v.variant_id, f.pair_id, f.stage_reached, b.sharpe
                      FROM fact_pair_funnel f JOIN dim_variant v USING (variant_key)
                      LEFT JOIN fact_backtest_result b ON b.variant_key = f.variant_key AND b.pair_id = f.pair_id
                                                       AND b.param_set_id = 'lb60_in2.0_out0.5')
           SELECT a.pair_id FROM f a JOIN f b USING (pair_id)
           WHERE a.variant_id = 'yf_raw_survivors' AND b.variant_id = 'yf_splitadj_survivors'
             AND (a.stage_reached <> b.stage_reached OR sign(a.sharpe) <> sign(b.sharpe))""",
        """SELECT a.pair_id FROM summary_variant_compare a JOIN summary_variant_compare b USING (pair_id, formation_end)
           WHERE a.variant_id = 'yf_raw_survivors' AND b.variant_id = 'yf_splitadj_survivors'
             AND (a.stage_reached <> b.stage_reached OR sign(a.sharpe) <> sign(b.sharpe))"""),
    "pair audit (one pair, all variants)": (
        """SELECT v.variant_id, f.stage_reached, f.reject_detail, b.sharpe, s.ticker
           FROM fact_pair_funnel f JOIN dim_variant v USING (variant_key)
           JOIN dim_security s ON s.security_key = f.security_key_a
           LEFT JOIN fact_backtest_result b ON b.variant_key = f.variant_key AND b.pair_id = f.pair_id
                                            AND b.param_set_id = 'lb60_in2.0_out0.5'
           WHERE f.pair_id = 'AMD:AVGO'""",
        "SELECT variant_id, stage_reached, reject_detail, sharpe FROM summary_variant_compare WHERE pair_id = 'AMD:AVGO'"),
}


def snapshot_meta(con):
    """meta.<t> (PostgreSQL) -> meta_<t> (DuckDB); JSONB detail stored as JSON text."""
    from dq import meta_log
    counts = {}
    with meta_log.connect().cursor() as cur:
        for t in META_TABLES:
            cur.execute(f"SELECT * FROM meta.{t}")
            df = pd.DataFrame(cur.fetchall(), columns=[d.name for d in cur.description])
            if "detail" in df:
                df["detail"] = df["detail"].map(lambda d: None if d is None else json.dumps(d, default=str))
            for c in df.columns:  # tz-aware -> naive UTC (DuckDB TIMESTAMP)
                if isinstance(df[c].dtype, pd.DatetimeTZDtype):
                    df[c] = df[c].dt.tz_convert("UTC").dt.tz_localize(None)
            con.register("snap", df)
            con.execute(f"CREATE OR REPLACE TABLE meta_{t} AS SELECT * FROM snap")
            con.unregister("snap")
            counts[t] = len(df)
    return counts


def ensure_meta_tables(con):
    """Empty meta_* tables when there is no snapshot yet, so summaries.sql always runs."""
    con.execute("""
        CREATE TABLE IF NOT EXISTS meta_data_variants (variant_id VARCHAR, source VARCHAR, cleaning_profile VARCHAR,
            universe_mode VARCHAR, gap_policy VARCHAR, split_adjust BOOLEAN, ticker_mapping BOOLEAN,
            dq_exclusions BOOLEAN, description VARCHAR, config_hash VARCHAR, created_at TIMESTAMP);
        CREATE TABLE IF NOT EXISTS meta_pipeline_runs (run_id VARCHAR, dag_id VARCHAR, task_id VARCHAR,
            variant_id VARCHAR, logical_date DATE, started_at TIMESTAMP, ended_at TIMESTAMP, status VARCHAR,
            rows_in BIGINT, rows_out BIGINT, rows_quarantined BIGINT, error VARCHAR, git_sha VARCHAR);
        CREATE TABLE IF NOT EXISTS meta_dq_check_results (result_id BIGINT, run_id VARCHAR, variant_id VARCHAR,
            dataset_id VARCHAR, check_name VARCHAR, severity VARCHAR, action VARCHAR, passed BOOLEAN,
            rows_checked BIGINT, rows_failed BIGINT, ticker VARCHAR, date_from DATE, date_to DATE, detail VARCHAR,
            quarantine_path VARCHAR, checked_at TIMESTAMP);
        CREATE TABLE IF NOT EXISTS meta_dq_issue_impact (impact_id BIGINT, issue_id BIGINT, variant_id VARCHAR,
            baseline_variant_id VARCHAR, pair_id VARCHAR, ticker VARCHAR, overlap_days INTEGER,
            stage_affected VARCHAR, stage_before VARCHAR, stage_after VARCHAR, sharpe_before DOUBLE,
            sharpe_after DOUBLE, verdict_changed BOOLEAN, run_id VARCHAR, formation_end DATE);""")


def load_scenarios(con):
    from dq.impact import load_scenarios as read
    rows = [{"scenario_id": k, "issue": v.get("issue"), "title": v["title"], "before_variant": v["before"],
             "after_variant": v["after"], "checks": ",".join(v.get("checks") or []),
             "focus_pairs": ",".join(v.get("focus_pairs") or []), "story": v.get("story"), "sort": i}
            for i, (k, v) in enumerate(read().items())]
    con.register("sc", pd.DataFrame(rows))
    con.execute("CREATE OR REPLACE TABLE summary_scenarios AS SELECT * FROM sc ORDER BY sort")
    con.unregister("sc")
    return len(rows)


def bench(con, repeat=20):
    out = {}
    for name, (facts_sql, summary_sql) in BENCH.items():
        res = []
        for sql in (facts_sql, summary_sql):
            con.execute(sql).fetchall()  # warm
            t0 = time.perf_counter()
            for _ in range(repeat):
                con.execute(sql).fetchall()
            res.append(round((time.perf_counter() - t0) / repeat * 1000, 2))
        out[name] = {"facts_ms": res[0], "summary_ms": res[1]}
        print(f"  bench {name:<38} facts {res[0]:>7.2f} ms   summary {res[1]:>7.2f} ms")
    return out


def refresh(con, source, timings=None):
    """Steps 2-4 on a connection whose meta_* tables are in place; returns {table: rows}."""
    apply_ddl(con)
    ensure_meta_tables(con)
    # a meta database (or demo snapshot) from before the column existed: no window known for its impact rows
    con.execute("ALTER TABLE meta_dq_issue_impact ADD COLUMN IF NOT EXISTS formation_end DATE")
    # meta.<table> views over the snapshot: the dashboard runs the same SQL against live PostgreSQL or this file
    con.execute("CREATE SCHEMA IF NOT EXISTS meta")
    for t in META_TABLES:
        con.execute(f"CREATE OR REPLACE VIEW meta.{t} AS SELECT * FROM main.meta_{t}")
    load_scenarios(con)
    con.execute(SUMMARIES.read_text())
    counts = {t: con.execute(f"SELECT count(*) FROM {t}").fetchall()[0][0] for t in SUMMARY_TABLES}
    con.execute("""CREATE OR REPLACE TABLE summary_refresh AS
                   SELECT ?::TIMESTAMP AS refreshed_at, ?::VARCHAR AS source, ?::VARCHAR AS counts_json,
                          ?::VARCHAR AS bench_json""",
                [dt.datetime.now(dt.timezone.utc).replace(tzinfo=None), source, json.dumps(counts),
                 json.dumps(timings) if timings else None])
    return counts


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--db", help=f"DuckDB file (default {db_path()})")
    p.add_argument("--no-meta", action="store_true", help="keep the meta_* tables in the file (mock data, tests)")
    p.add_argument("--bench", action="store_true", help="time dashboard queries on facts vs. summaries")
    p.add_argument("--run-id", help="Airflow run id <dag_id>.<task_id>.<ds>.<try>")
    args = p.parse_args(argv)

    meta_log = None
    if not args.no_meta:
        from dq import meta_log
    run_id = meta_log.log_run_start("refresh_summaries", run_id=args.run_id) if meta_log else None
    try:
        con = connect(args.db, s3=False)
        con.execute("BEGIN")
        if meta_log:
            snap = snapshot_meta(con)
            print(f"[refresh_summaries] meta snapshot: {snap}")
        counts = refresh(con, "meta snapshot" if meta_log else "file")
        con.execute("COMMIT")
        timings = bench(con) if args.bench else None
        if timings:
            con.execute("UPDATE summary_refresh SET bench_json = ?", [json.dumps(timings)])
        for t, n in counts.items():
            print(f"  {t:<26} {n:>7} rows")
        if run_id:
            meta_log.log_run_end(run_id, rows_out=sum(counts.values()), rows_quarantined=0)
        return 0
    except Exception as e:
        if run_id:
            meta_log.log_run_end(run_id, status="failed", error=repr(e))
        traceback.print_exc()
        return 1


if __name__ == "__main__":
    sys.exit(main())
