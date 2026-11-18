"""#33: processed/prices/ -> fact_daily_price (idempotent, one variant, one date or a window).

    python warehouse/load_prices.py --variant yf_clean_survivors --date 2024-06-10
    python warehouse/load_prices.py --variant yf_clean_survivors --start 2022-01-01 --end 2024-12-31

In one transaction: DELETE the variant's rows of the window, then INSERT the staging rows of the window, so loading
the same input twice gives identical counts (DoD). The warehouse mirrors staging: a window with no staging files
ends up empty.

Keys:
  * variant_key  dim_variant by variant_id (run init_db.py first)
  * date_key     yyyymmdd, must exist in dim_date
  * security_key as of trade_date: staging `ticker` (else `source_ticker`) -> security_id through any dim_security
                 version with that symbol (the one valid on trade_date first, then the current one), then the version
                 of that security valid on trade_date. So META rows before 2022-06-09 get the FB version, FRCB rows
                 before the delisting get the FRC version.

Checks (meta.dq_check_results, dataset wh.fact_daily_price), all critical/block -> exit 2, nothing written:
  security_resolved, date_resolved, unique_key.
`run_id` on the loaded rows is this loader's run (the staging run that wrote the input stays in meta.pipeline_runs).

    python warehouse/load_prices.py --selftest      # as-of key resolution on synthetic rows (FB/META, FRC/FRCB)

Exit codes: 0 ok, 1 error (run failed), 2 a check blocked (run blocked).
"""
import argparse
import datetime as dt
import sys
import traceback
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # noqa: E402 (no PYTHONPATH)
from warehouse.common import LAKE, connect, db_path, lake_files

DATASET = "wh.fact_daily_price"
COLS = ["open", "high", "low", "close", "adj_close", "volume", "split_factor", "ret_1d", "is_filled"]


class Blocked(Exception):
    pass


def window(args):
    if args.date:
        return args.date, args.date
    if not (args.start and args.end) or args.start > args.end:
        raise SystemExit("give --date or --start <= --end")
    return args.start, args.end


def staging_files(con, variant_id, start, end):
    files = lake_files(con, f"{LAKE}/processed/prices/variant_id={variant_id}/dt=*/*.parquet")
    keep = []
    for f in files:
        part = next((p for p in f.split("/") if p.startswith("dt=")), None)
        if part and start <= dt.date.fromisoformat(part[3:]) <= end:
            keep.append(f)
    return keep


def stage(con, files, variant_key):
    """Temp table `raw_src` (staging rows of the files) -> `src` with resolved keys (null where unresolved)."""
    if files:
        file_list = "[" + ", ".join(f"'{f}'" for f in files) + "]"
        con.execute(f"""CREATE OR REPLACE TEMP TABLE raw_src AS
                        SELECT ticker, source_ticker, trade_date, {', '.join(COLS)}
                        FROM read_parquet({file_list}, hive_partitioning = false)""")
    else:
        con.execute(f"""CREATE OR REPLACE TEMP TABLE raw_src AS
                        SELECT NULL::VARCHAR AS ticker, NULL::VARCHAR AS source_ticker, NULL::DATE AS trade_date,
                               {', '.join(f'NULL::{t} AS {c}' for c, t in zip(COLS, ['DOUBLE'] * 5 + ['BIGINT', 'DOUBLE', 'DOUBLE', 'BOOLEAN']))}
                        LIMIT 0""")
    return resolve_keys(con, variant_key)


def resolve_keys(con, variant_key):
    """raw_src -> temp table `src` with variant_key, security_key (as of trade_date), date_key; returns row count."""
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE src AS
        WITH syms AS (SELECT DISTINCT ticker, source_ticker, trade_date FROM raw_src),
        cand AS (   -- security_id per (symbol, date): ticker first, source_ticker as fallback
            SELECT s.ticker, s.source_ticker, s.trade_date, d.security_id,
                   row_number() OVER (PARTITION BY s.ticker, s.source_ticker, s.trade_date
                                      ORDER BY (d.ticker = s.ticker) DESC,
                                               (s.trade_date BETWEEN d.valid_from AND d.valid_to) DESC,
                                               d.is_current DESC, d.valid_from DESC) AS rn
            FROM syms s JOIN dim_security d ON d.ticker IN (s.ticker, s.source_ticker)),
        sec AS (
            SELECT c.ticker, c.source_ticker, c.trade_date, v.security_key
            FROM cand c JOIN dim_security v
              ON v.security_id = c.security_id AND c.trade_date BETWEEN v.valid_from AND v.valid_to
            WHERE c.rn = 1)
        SELECT {variant_key} AS variant_key, sec.security_key, dd.date_key, r.*
        FROM raw_src r
        LEFT JOIN sec USING (ticker, source_ticker, trade_date)
        LEFT JOIN dim_date dd ON dd.date = r.trade_date""")
    return con.execute("SELECT count(*) FROM src").fetchall()[0][0]


def checks(con):
    """[(check_name, passed, rows_failed, failures DataFrame)]; failures grouped per ticker + date range."""
    out = []
    for name, cond in [("security_resolved", "security_key IS NULL"), ("date_resolved", "date_key IS NULL")]:
        bad = con.execute(f"""SELECT ticker, min(trade_date) AS date_from, max(trade_date) AS date_to, count(*) AS n
                              FROM src WHERE {cond} GROUP BY ticker ORDER BY ticker""").df()
        out.append((name, bad.empty, int(bad.n.sum()) if len(bad) else 0, bad))
    dup = con.execute("""SELECT ticker, min(trade_date) AS date_from, max(trade_date) AS date_to, sum(n) AS n
                         FROM (SELECT any_value(ticker) AS ticker, any_value(trade_date) AS trade_date, count(*) AS n
                               FROM src WHERE security_key IS NOT NULL AND date_key IS NOT NULL
                               GROUP BY security_key, date_key HAVING count(*) > 1)
                         GROUP BY ticker ORDER BY ticker""").df()
    out.append(("unique_key", dup.empty, int(dup.n.sum()) if len(dup) else 0, dup))
    return out


def log_checks(meta_log, run_id, variant_id, rows_checked, results):
    rows = []
    for name, passed, n_failed, bad in results:
        base = dict(run_id=run_id, dataset_id=DATASET, check_name=name, severity="critical", action="block",
                    variant_id=variant_id, rows_checked=rows_checked)
        if passed:
            rows.append({**base, "passed": True, "rows_failed": 0})
        else:
            rows += [{**base, "passed": False, "rows_failed": int(b.n), "ticker": b.ticker,
                      "date_from": b.date_from, "date_to": b.date_to} for b in bad.itertuples()]
    meta_log.log_checks(rows)


def load(con, variant_key, start, end):
    """Delete-then-insert of the window; returns (deleted, inserted). Caller owns the transaction."""
    k0, k1 = int(start.strftime("%Y%m%d")), int(end.strftime("%Y%m%d"))
    deleted = con.execute("DELETE FROM fact_daily_price WHERE variant_key = ? AND date_key BETWEEN ? AND ?",
                          [variant_key, k0, k1]).fetchall()[0][0]
    inserted = con.execute(f"""
        INSERT INTO fact_daily_price
            (variant_key, security_key, date_key, source_ticker, {', '.join(COLS)}, run_id)
        SELECT variant_key, security_key, date_key, source_ticker, {', '.join(COLS)}, getvariable('run_id')
        FROM src WHERE date_key BETWEEN ? AND ?""", [k0, k1]).fetchall()[0][0]
    return deleted, inserted


def selftest(db):
    """As-of security resolution on synthetic rows against the dim_security of `db` (needs init_db.py)."""
    import pandas as pd
    con = connect(db, s3=False)
    cases = [  # (ticker, source_ticker, trade_date, expected version ticker)
        ("META", "META", "2022-01-03", "FB"), ("META", "FB", "2022-01-03", "FB"), ("META", "META", "2023-01-03", "META"),
        ("FRCB", "FRCB", "2023-04-27", "FRC"), ("FRCB", "FRCB", "2023-05-03", "FRCB"), ("NVDA", "NVDA", "2024-06-10", "NVDA"),
        ("NOPE", "NOPE", "2024-06-10", None)]
    df = pd.DataFrame([c[:3] for c in cases], columns=["ticker", "source_ticker", "trade_date"])
    df["trade_date"] = pd.to_datetime(df.trade_date).dt.date
    for c in COLS:
        df[c] = False if c == "is_filled" else 1.0
    con.register("df", df)
    con.execute("CREATE OR REPLACE TEMP TABLE raw_src AS SELECT * FROM df")
    resolve_keys(con, 0)
    got = con.execute("""SELECT s.ticker, s.source_ticker, CAST(s.trade_date AS VARCHAR), d.ticker
                         FROM src s LEFT JOIN dim_security d USING (security_key)""").fetchall()
    got = {g[:3]: g[3] for g in got}
    bad = [(c, got.get(c[:3])) for c in cases if got.get(c[:3]) != c[3]]
    for c in cases:
        print(f"  {c[0]:<5} src={c[1]:<5} {c[2]} -> {got.get(c[:3])}  (expected {c[3]})")
    if bad:
        raise SystemExit(f"selftest FAILED: {bad}")
    print("selftest OK")
    return 0


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--selftest", action="store_true", help="check as-of key resolution (no lake, no meta)")
    p.add_argument("--variant")
    p.add_argument("--date", type=dt.date.fromisoformat, help="one trade date (daily DAG: {{ ds }})")
    p.add_argument("--start", type=dt.date.fromisoformat)
    p.add_argument("--end", type=dt.date.fromisoformat, help="inclusive")
    p.add_argument("--run-id", help="Airflow run id <dag_id>.<task_id>.<ds>.<try>")
    p.add_argument("--db", help=f"DuckDB file (default {db_path()})")
    args = p.parse_args(argv)
    if args.selftest:
        return selftest(args.db)
    if not args.variant:
        p.error("--variant is required")
    start, end = window(args)

    from dq import meta_log
    vid = args.variant
    run_id = meta_log.log_run_start(f"load_prices__{vid}" if not args.run_id else None, variant_id=vid,
                                    logical_date=end, run_id=args.run_id)
    print(f"[load_prices] run_id={run_id} variant={vid} window={start}..{end}", flush=True)
    rows_in = None
    try:
        con = connect(args.db)
        key = con.execute("SELECT variant_key FROM dim_variant WHERE variant_id = ?", [vid]).fetchall()
        if not key:
            raise SystemExit(f"variant {vid!r} not in dim_variant: run `python warehouse/init_db.py` first")
        variant_key = key[0][0]
        files = staging_files(con, vid, start, end)
        rows_in = stage(con, files, variant_key)
        print(f"  {len(files)} staging files, {rows_in} rows", flush=True)

        results = checks(con)
        log_checks(meta_log, run_id, vid, rows_in, results)
        failed = [(n, k, bad) for n, ok, k, bad in results if not ok]
        if failed:
            raise Blocked("; ".join(f"{n}: {k} rows ({', '.join(bad.ticker.astype(str).head(10))})"
                                    for n, k, bad in failed))

        con.execute("SET VARIABLE run_id = ?", [run_id])
        con.execute("BEGIN")
        deleted, inserted = load(con, variant_key, start, end)
        con.execute("COMMIT")
        total = con.execute("SELECT count(*) FROM fact_daily_price WHERE variant_key = ?", [variant_key]).fetchall()[0][0]
        print(f"  deleted {deleted}, inserted {inserted}; fact_daily_price[{vid}] = {total} rows", flush=True)
        meta_log.log_run_end(run_id, rows_in=rows_in, rows_out=inserted, rows_quarantined=0, status="success")
        return 0
    except Blocked as e:
        meta_log.log_run_end(run_id, rows_in=rows_in, rows_out=0, status="blocked", error=str(e))
        print(f"[load_prices] BLOCKED: {e}", flush=True)
        return 2
    except BaseException as e:
        meta_log.log_run_end(run_id, rows_in=rows_in, status="failed", error=repr(e))
        traceback.print_exc()
        return 1


if __name__ == "__main__":
    sys.exit(main())
