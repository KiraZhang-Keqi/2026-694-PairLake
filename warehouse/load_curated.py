"""#44: curated/{pair_funnel,pair_stats,signals,backtest}/ -> fact_pair_funnel, fact_pair_stats, fact_signal,
fact_backtest_result (idempotent, one variant per run).

    python warehouse/load_curated.py --variant yf_clean_survivors
    python warehouse/load_curated.py --variant yf_clean_survivors --tables pair_funnel,backtest
    python warehouse/load_curated.py --variant yf_raw_survivors --source-dir /tmp/curated --no-meta   # local files

Input: s3://lake/curated/<table>/variant_id=<id>/window=<start>_<end>[__<output-set>]/*.parquet
(docs/contracts/curated.md), or the same layout under --source-dir. Legacy flat files are used only when no
window-scoped files exist for that table and variant. A table with no files is skipped; an empty window Parquet
file still replaces its encoded window.

In one transaction per variant: for every table, DELETE the variant's rows of the window found in the input, then
INSERT the input (docs/contracts/warehouse.md rule 4):
  * pair_funnel, pair_stats  window = the formation_end dates in the input
  * backtest                 window = the test_start dates in the input
  * signals                  window = [min(trade_date), max(trade_date)] of the input
Loading the same input twice gives identical counts.

Keys (contract "Facts" substitutions):
  * variant_key                    dim_variant by variant_id
  * security_key_a / _b            ticker_a / ticker_b as of formation_end through dim_security (SCD2), same rule as
                                   load_prices.py: a symbol -> its security_id -> the version valid on that date
  * sector_key                     dim_sector by sector name
  * formation_end_key, date_key,   yyyymmdd, must exist in dim_date
    test_start_key

Checks (meta.dq_check_results, dataset wh.fact_<table>), all critical/block -> exit 2, nothing written:
  security_resolved, sector_resolved, date_resolved, unique_key.

Exit codes: 0 ok, 1 error (run failed), 2 a check blocked (run blocked).
"""
import argparse
import datetime as dt
import os
import re
import sys
import traceback
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # noqa: E402 (no PYTHONPATH)
from warehouse.common import LAKE, apply_ddl, connect, db_path, lake_files

TABLES = {
    # curated table: (fact table, grain in the fact, columns copied as-is)
    "pair_funnel": ("fact_pair_funnel", ["pair_id", "formation_end_key"],
                    ["pair_id", "formation_start", "n_obs", "stage_reached", "reject_reason", "reject_detail", "corr",
                     "coint_pvalue", "corr_threshold", "coint_threshold"]),
    "pair_stats": ("fact_pair_stats", ["pair_id", "formation_end_key"],
                   ["pair_id", "formation_start", "n_obs", "corr", "hedge_ratio", "intercept", "coint_pvalue",
                    "half_life", "spread_mean", "spread_std"]),
    "signals": ("fact_signal", ["pair_id", "param_set_id", "date_key"],
                ["pair_id", "param_set_id", "price_a", "price_b", "spread", "spread_mean", "spread_std", "zscore",
                 "signal", "position"]),
    "backtest": ("fact_backtest_result", ["pair_id", "param_set_id", "test_start_key"],
                 ["pair_id", "param_set_id", "lookback", "entry_z", "exit_z", "test_end", "n_days", "n_trades",
                  "days_in_market", "total_return", "sharpe", "max_drawdown", "worst_day"]),
}
ORDER = ["pair_funnel", "pair_stats", "signals", "backtest"]


class Blocked(Exception):
    pass


def files_for(con, table, variant_id, source_dir=None, window=None):
    if source_dir:
        d = Path(source_dir) / table / f"variant_id={variant_id}"
        if not d.is_dir():
            return []
        if window is not None:
            start, end, suffix = window
            label = f"{start}_{end}" + (f"__{suffix}" if suffix else "")
            return sorted(str(p) for p in d.glob(f"window={label}/*.parquet"))
        windowed = sorted(str(p) for p in d.glob("window=*/*.parquet"))
        return windowed or sorted(str(p) for p in d.glob("*.parquet"))
    base = f"{LAKE}/curated/{table}/variant_id={variant_id}"
    if window is not None:
        start, end, suffix = window
        label = f"{start}_{end}" + (f"__{suffix}" if suffix else "")
        return sorted(set(lake_files(con, f"{base}/window={label}/*.parquet")))
    windowed = lake_files(con, f"{base}/window=*/*.parquet")

    # Prefer the complete parameter grid over diagnostic subsets
    # for the same signal window.
    if table == "signals" and windowed:
        grid_windows = set()
        for file in windowed:
            match = WINDOW_PATH.search(str(file))
            if match and "__grid/" in str(file):
                grid_windows.add(match.group(1, 2))

        if grid_windows:
            windowed = [
                file for file in windowed
                if (
                    (match := WINDOW_PATH.search(str(file))) is None
                    or match.group(1, 2) not in grid_windows
                    or "__grid/" in str(file)
                )
            ]

    return sorted(set(windowed or lake_files(con, f"{base}/*.parquet")))


WINDOW_PATH = re.compile(
    r"(?:^|/)window=(\d{4}-\d{2}-\d{2})_(\d{4}-\d{2}-\d{2})(?:__[^/]+)?(?:/|$)"
)


def windows_for(files):
    """Return unique date windows encoded in curated paths."""
    windows = set()
    for path in files:
        normalized = str(path).replace("\\", "/")
        if "/window=" not in normalized:
            continue
        match = WINDOW_PATH.search(normalized)
        if not match:
            raise ValueError(f"invalid curated window path: {path}")
        windows.add((match.group(1), match.group(2)))
    return sorted(windows)


def _security_sql(ticker_col, date_col, out_col):
    """Correlated lookup: symbol -> security_id (version with that ticker valid on the date first, then current),
    then that security's version valid on the date. Same rule as load_prices.resolve_keys."""
    return f"""(SELECT v.security_key FROM dim_security v
                WHERE v.security_id = (SELECT d.security_id FROM dim_security d WHERE d.ticker = r.{ticker_col}
                                       ORDER BY (r.{date_col} BETWEEN d.valid_from AND d.valid_to) DESC,
                                                d.is_current DESC, d.valid_from DESC LIMIT 1)
                  AND r.{date_col} BETWEEN v.valid_from AND v.valid_to) AS {out_col}"""


def _date_key(col):
    return f"(SELECT dd.date_key FROM dim_date dd WHERE dd.date = CAST(r.{col} AS DATE))"


def stage(con, table, files, variant_key):
    """Temp table src_<table> with the fact's columns (keys null where unresolved) + audit columns; returns rows."""
    file_list = "[" + ", ".join(f"'{f}'" for f in files) + "]"
    con.execute(f"CREATE OR REPLACE TEMP TABLE raw_{table} AS SELECT * FROM read_parquet({file_list}, "
                f"hive_partitioning = false, union_by_name = true)")
    fact, _, cols = TABLES[table]
    copied = ", ".join(f"r.{c}" for c in cols)
    if table in ("pair_funnel", "pair_stats"):
        extra = f"""{_security_sql('ticker_a', 'formation_end', 'security_key_a')},
                    {_security_sql('ticker_b', 'formation_end', 'security_key_b')},
                    {_date_key('formation_end')} AS formation_end_key,
                    r.ticker_a, r.ticker_b, CAST(r.formation_end AS DATE) AS _date"""
        if table == "pair_funnel":
            extra += ", (SELECT s.sector_key FROM dim_sector s WHERE s.sector_name = r.sector) AS sector_key, r.sector"
    elif table == "signals":
        extra = f"{_date_key('trade_date')} AS date_key, CAST(r.trade_date AS DATE) AS _date"
    else:
        extra = f"{_date_key('test_start')} AS test_start_key, CAST(r.test_start AS DATE) AS _date"
    con.execute(f"""CREATE OR REPLACE TEMP TABLE src_{table} AS
                    SELECT {variant_key} AS variant_key, {copied}, {extra} FROM raw_{table} r""")
    return con.execute(f"SELECT count(*) FROM src_{table}").fetchall()[0][0]


def checks(con, table):
    """[(check_name, passed, rows_failed, failures DataFrame with ticker/date_from/date_to/n)]."""
    src = f"src_{table}"
    _, grain, _ = TABLES[table]
    date_key = {"pair_funnel": "formation_end_key", "pair_stats": "formation_end_key", "signals": "date_key",
                "backtest": "test_start_key"}[table]
    out = []
    if table in ("pair_funnel", "pair_stats"):
        bad = con.execute(f"""
            SELECT ticker, min(_date) AS date_from, max(_date) AS date_to, count(*) AS n FROM (
                SELECT ticker_a AS ticker, _date FROM {src} WHERE security_key_a IS NULL
                UNION ALL SELECT ticker_b, _date FROM {src} WHERE security_key_b IS NULL)
            GROUP BY ticker ORDER BY ticker""").df()
        out.append(("security_resolved", bad.empty, int(bad.n.sum()) if len(bad) else 0, bad))
    if table == "pair_funnel":
        bad = con.execute(f"""SELECT sector AS ticker, min(_date) AS date_from, max(_date) AS date_to, count(*) AS n
                              FROM {src} WHERE sector_key IS NULL GROUP BY sector""").df()
        out.append(("sector_resolved", bad.empty, int(bad.n.sum()) if len(bad) else 0, bad))
    bad = con.execute(f"""SELECT NULL AS ticker, min(_date) AS date_from, max(_date) AS date_to, count(*) AS n
                          FROM {src} WHERE {date_key} IS NULL HAVING count(*) > 0""").df()
    out.append(("date_resolved", bad.empty, int(bad.n.sum()) if len(bad) else 0, bad))
    bad = con.execute(f"""SELECT any_value(pair_id) AS ticker, min(_date) AS date_from, max(_date) AS date_to,
                                 sum(n) AS n
                          FROM (SELECT pair_id, any_value(_date) AS _date, count(*) AS n FROM {src}
                                GROUP BY {', '.join(grain)} HAVING count(*) > 1)
                          HAVING count(*) > 0""").df()
    out.append(("unique_key", bad.empty, int(bad.n.sum()) if len(bad) else 0, bad))
    return out


def load(con, table, variant_key, windows=()):
    """Delete-then-insert of the input's window; returns (deleted, inserted). Caller owns the transaction."""
    fact, _, cols = TABLES[table]
    src = f"src_{table}"
    if table in ("pair_funnel", "pair_stats"):
        date_key = "formation_end_key"
        keys = ["security_key_a", "security_key_b", "formation_end_key"] + (["sector_key"] if table == "pair_funnel" else [])
    elif table == "backtest":
        date_key = "test_start_key"
        keys = ["test_start_key"]
    else:
        date_key = "date_key"
        keys = ["date_key"]

    if windows:
        if table in ("pair_funnel", "pair_stats"):
            bounds = sorted({(end, end) for _, end in windows})
        elif table == "backtest":
            bounds = sorted({(start, start) for start, _ in windows})
        else:
            bounds = sorted(set(windows))
        where = "(" + " OR ".join(
            f"{date_key} IN (SELECT date_key FROM dim_date WHERE date BETWEEN ? AND ?)"
            for _ in bounds
        ) + ")"
        params = [variant_key, *(value for bound in bounds for value in bound)]
    else:
        if table in ("pair_funnel", "pair_stats", "backtest"):
            where = f"{date_key} IN (SELECT DISTINCT {date_key} FROM {src})"
        else:
            where = f"{date_key} BETWEEN (SELECT min({date_key}) FROM {src}) AND (SELECT max({date_key}) FROM {src})"
        params = [variant_key]
    deleted = con.execute(f"DELETE FROM {fact} WHERE variant_key = ? AND {where}", params).fetchall()[0][0]
    all_cols = ["variant_key"] + keys + cols
    inserted = con.execute(f"""INSERT INTO {fact} ({', '.join(all_cols)}, run_id)
                               SELECT {', '.join(all_cols)}, getvariable('run_id') FROM {src}""").fetchall()[0][0]
    return deleted, inserted


class _NoMeta:
    """Stand-in for dq.meta_log with --no-meta (local tests, mock data): prints instead of writing PostgreSQL."""

    @staticmethod
    def log_run_start(task_id=None, *, variant_id=None, run_id=None, **_):
        return run_id or f"local.{task_id}.{os.getpid()}"

    @staticmethod
    def log_run_end(run_id, **kw):
        print(f"  [no-meta] run {run_id}: {kw.get('status', 'success')}")

    @staticmethod
    def log_checks(rows):
        failed = [r for r in rows if not r["passed"]]
        for r in failed:
            print(f"  [no-meta] check {r['dataset_id']}.{r['check_name']} FAILED: {r.get('ticker')} {r.get('rows_failed')}")
        return [None] * len(rows)


def log_checks(meta_log, run_id, variant_id, table, rows_checked, results):
    rows = []
    for name, passed, n_failed, bad in results:
        base = dict(run_id=run_id, dataset_id=f"wh.{TABLES[table][0]}", check_name=name, severity="critical",
                    action="block", variant_id=variant_id, rows_checked=rows_checked)
        if passed:
            rows.append({**base, "passed": True, "rows_failed": 0})
        else:
            rows += [{**base, "passed": False, "rows_failed": int(b.n), "ticker": b.ticker,
                      "date_from": b.date_from, "date_to": b.date_to} for b in bad.itertuples()]
    meta_log.log_checks(rows)


def prepare_daily_state(con, variant_key, variant_id, scope):
    start, end, suffix = scope
    start, end = dt.date.fromisoformat(str(start)), dt.date.fromisoformat(str(end))
    if suffix != "grid" or start > end:
        raise Blocked("daily position state requires a scoped grid window")
    columns = {row[0] for row in con.execute("DESCRIBE raw_signals").fetchall()}
    required = {"model_formation_start", "model_formation_end", "model_hedge_ratio"}
    if not required.issubset(columns):
        raise Blocked("daily signals lack formation and hedge-ratio state")
    if "variant_id" in columns:
        wrong_variant = con.execute(
            "SELECT count(*) FROM raw_signals WHERE variant_id IS NULL OR variant_id <> ?",
            [variant_id],
        ).fetchone()[0]
        if wrong_variant:
            raise Blocked("daily signals contain a different variant")
    start, end = str(start), str(end)
    trading = con.execute(
        "SELECT count(*) FROM dim_date WHERE is_trading_day AND date IN (?, ?)",
        [start, end],
    ).fetchone()[0]
    if trading != (1 if start == end else 2):
        raise Blocked("daily state window must start and end on known trading dates")
    invalid = con.execute("""
        SELECT count(*) FROM raw_signals r
        LEFT JOIN dim_date d ON d.date = r.trade_date
        WHERE r.trade_date IS NULL OR r.trade_date NOT BETWEEN ? AND ?
           OR d.date IS NULL OR NOT d.is_trading_day
           OR r.position IS NULL OR r.position NOT IN (-1, 0, 1)
           OR (r.position <> 0 AND
               (r.model_formation_start IS NULL OR r.model_formation_end IS NULL
                OR r.model_formation_start > r.model_formation_end
                OR r.model_formation_end >= r.trade_date
                OR r.model_hedge_ratio IS NULL OR NOT isfinite(r.model_hedge_ratio)
                OR r.price_a IS NULL OR r.price_b IS NULL
                OR NOT isfinite(r.price_a) OR NOT isfinite(r.price_b)
                OR r.price_a <= 0 OR r.price_b <= 0))
    """, [start, end]).fetchone()[0]
    if invalid:
        raise Blocked(f"invalid daily position state: {invalid} rows")
    con.execute("""
        CREATE OR REPLACE TEMP TABLE daily_state_new AS
        SELECT CAST(trade_date AS DATE) AS state_date, pair_id, param_set_id, position,
               CAST(model_formation_start AS DATE) AS model_formation_start,
               CAST(model_formation_end AS DATE) AS model_formation_end,
               model_hedge_ratio, price_a, price_b
        FROM raw_signals WHERE position <> 0
    """)
    later = con.execute(
        "SELECT count(*) FROM daily_position_snapshots WHERE variant_key = ? AND state_date > ?",
        [variant_key, end],
    ).fetchone()[0]
    if later:
        existing_days = con.execute("""
            SELECT count(*) FROM dim_date d LEFT JOIN daily_position_snapshots s
              ON s.variant_key = ? AND s.state_date = d.date
            WHERE d.is_trading_day AND d.date BETWEEN ? AND ? AND s.state_date IS NULL
        """, [variant_key, start, end]).fetchone()[0]
        changed = con.execute("""
            SELECT count(*) FROM (
                (SELECT * FROM daily_state_new EXCEPT
                 SELECT state_date, pair_id, param_set_id, position, model_formation_start,
                        model_formation_end, model_hedge_ratio, price_a, price_b
                 FROM daily_position_state WHERE variant_key = ? AND state_date BETWEEN ? AND ?)
                UNION ALL
                (SELECT state_date, pair_id, param_set_id, position, model_formation_start,
                        model_formation_end, model_hedge_ratio, price_a, price_b
                 FROM daily_position_state WHERE variant_key = ? AND state_date BETWEEN ? AND ?
                 EXCEPT SELECT * FROM daily_state_new)
            )
        """, [variant_key, start, end, variant_key, start, end]).fetchone()[0]
        signal_columns = ", ".join(["pair_id", "param_set_id", "date_key"] + TABLES["signals"][2][2:])
        signal_changed = con.execute(f"""
            SELECT count(*) FROM (
                (SELECT {signal_columns} FROM src_signals EXCEPT
                 SELECT {signal_columns} FROM fact_signal
                 WHERE variant_key = ? AND date_key IN
                    (SELECT date_key FROM dim_date WHERE date BETWEEN ? AND ?))
                UNION ALL
                (SELECT {signal_columns} FROM fact_signal
                 WHERE variant_key = ? AND date_key IN
                    (SELECT date_key FROM dim_date WHERE date BETWEEN ? AND ?)
                 EXCEPT SELECT {signal_columns} FROM src_signals)
            )
        """, [variant_key, start, end, variant_key, start, end]).fetchone()[0]
        if existing_days or changed or signal_changed:
            raise Blocked("changed position state has later daily snapshots; replay is required")
    return start, end


def load_daily_state(con, variant_key, run_id, start, end):
    con.execute("DELETE FROM daily_position_state WHERE variant_key = ? AND state_date BETWEEN ? AND ?",
                [variant_key, start, end])
    con.execute("INSERT INTO daily_position_state SELECT ?, * FROM daily_state_new", [variant_key])
    con.execute("DELETE FROM daily_position_snapshots WHERE variant_key = ? AND state_date BETWEEN ? AND ?",
                [variant_key, start, end])
    con.execute("""
        INSERT INTO daily_position_snapshots
        SELECT ?, d.date, count(s.pair_id), ?
        FROM dim_date d LEFT JOIN daily_state_new s ON s.state_date = d.date
        WHERE d.is_trading_day AND d.date BETWEEN ? AND ?
        GROUP BY d.date
    """, [variant_key, run_id, start, end])


def run(con, meta_log, run_id, variant_id, tables, source_dir=None, *, window_scope=None,
        persist_daily_state=False):
    """Stage, check and load `tables` for one variant; returns {table: (rows_in, deleted, inserted)}."""
    key = con.execute("SELECT variant_key FROM dim_variant WHERE variant_id = ?", [variant_id]).fetchall()
    if not key:
        raise SystemExit(f"variant {variant_id!r} not in dim_variant: run `python warehouse/init_db.py` first")
    variant_key = key[0][0]
    files_by_table = {
        t: files_for(con, t, variant_id, source_dir,
                     window_scope[t] if window_scope is not None else None)
        for t in tables
    }
    if window_scope is not None:
        missing = [t for t, files in files_by_table.items() if not files]
        if missing:
            raise Blocked(f"missing requested curated output for {variant_id}: {', '.join(missing)}")
    staged, failed = {}, []
    for t in tables:
        files = files_by_table[t]
        if not files:
            print(f"  {t:<12} no files, skipped", flush=True)
            continue
        n = stage(con, t, files, variant_key)
        if window_scope is not None and t in ("signals", "backtest"):
            start, end, _ = window_scope[t]
            condition = (
                "_date IS NULL OR _date NOT BETWEEN ? AND ?"
                if t == "signals"
                else "_date IS NULL OR _date <> ? OR test_end IS NULL OR CAST(test_end AS DATE) <> ?"
            )
            invalid = con.execute(
                f"SELECT count(*) FROM src_{t} WHERE {condition}", [start, end]
            ).fetchone()[0]
            if invalid:
                raise Blocked(f"{t}: {invalid} rows do not match requested test window {start}..{end}")
        res = checks(con, t)
        log_checks(meta_log, run_id, variant_id, t, n, res)
        failed += [(t, name, k, bad) for name, ok, k, bad in res if not ok]
        staged[t] = (n, windows_for(files))
        print(f"  {t:<12} {len(files)} files, {n} rows", flush=True)
    if failed:
        raise Blocked("; ".join(f"{t}.{name}: {k} rows ({', '.join(bad.ticker.astype(str).head(10))})"
                                for t, name, k, bad in failed))
    state_window = None
    if persist_daily_state:
        if window_scope is None or "signals" not in staged:
            raise Blocked("daily position state requires scoped signals")
        state_window = prepare_daily_state(con, variant_key, variant_id, window_scope["signals"])
    con.execute("SET VARIABLE run_id = ?", [run_id])
    con.execute("BEGIN")
    out = {}
    try:
        for t, (n, windows) in staged.items():
            deleted, inserted = load(con, t, variant_key, windows)
            out[t] = (n, deleted, inserted)
        if state_window is not None:
            load_daily_state(con, variant_key, run_id, *state_window)
        con.execute("COMMIT")
    except Exception:
        con.execute("ROLLBACK")
        raise
    for t, (n, d, i) in out.items():
        total = con.execute(f"SELECT count(*) FROM {TABLES[t][0]} WHERE variant_key = ?", [variant_key]).fetchall()[0][0]
        print(f"  {TABLES[t][0]:<22} deleted {d}, inserted {i}; total[{variant_id}] = {total}", flush=True)
    return out


def main(argv=None):
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--variant", required=True)
    p.add_argument("--tables", default=",".join(ORDER), help=f"comma list of {ORDER}")
    p.add_argument("--source-dir", help="local folder with <table>/variant_id=<id>/*.parquet instead of s3://lake/curated")
    p.add_argument("--run-id", help="Airflow run id <dag_id>.<task_id>.<ds>.<try>")
    p.add_argument("--db", help=f"DuckDB file (default {db_path()})")
    p.add_argument("--no-meta", action="store_true", help="do not write meta.* (local tests)")
    p.add_argument("--persist-daily-state", action="store_true",
                   help="atomically persist open daily positions from scoped grid signals")
    for name in ("formation-start", "formation-end", "test-start", "test-end"):
        p.add_argument(f"--{name}", type=dt.date.fromisoformat)
    args = p.parse_args(argv)
    tables = [t.strip() for t in args.tables.split(",") if t.strip()]
    unknown = set(tables) - set(TABLES)
    if unknown:
        p.error(f"unknown tables {sorted(unknown)}")
    dates = (args.formation_start, args.formation_end, args.test_start, args.test_end)
    if any(value is not None for value in dates):
        if any(value is None for value in dates):
            p.error("all four formation and test dates are required when selecting windows")
        fs, fe, ts, te = dates
        if not fs <= fe < ts <= te:
            p.error("need formation_start <= formation_end < test_start <= test_end")
        window_scope = {
            "pair_funnel": (fs, fe, None),
            "pair_stats": (fs, fe, None),
            "signals": (ts, te, "grid"),
            "backtest": (ts, te, "grid"),
        }
    else:
        window_scope = None

    if args.no_meta:
        meta_log = _NoMeta()
    else:
        from dq import meta_log
    vid = args.variant
    run_id = meta_log.log_run_start(f"load_curated__{vid}" if not args.run_id else None, variant_id=vid,
                                    run_id=args.run_id)
    print(f"[load_curated] run_id={run_id} variant={vid} tables={tables}", flush=True)
    rows_in = None
    try:
        con = connect(args.db, s3=not args.source_dir)
        apply_ddl(con)
        out = run(con, meta_log, run_id, vid, tables, args.source_dir, window_scope=window_scope,
                  persist_daily_state=args.persist_daily_state)
        rows_in = sum(v[0] for v in out.values())
        meta_log.log_run_end(run_id, rows_in=rows_in, rows_out=sum(v[2] for v in out.values()), rows_quarantined=0,
                             status="success")
        return 0
    except Blocked as e:
        meta_log.log_run_end(run_id, rows_in=rows_in, rows_out=0, status="blocked", error=str(e))
        print(f"[load_curated] BLOCKED: {e}", flush=True)
        return 2
    except BaseException as e:
        meta_log.log_run_end(run_id, rows_in=rows_in, status="failed", error=repr(e))
        traceback.print_exc()
        return 1


if __name__ == "__main__":
    sys.exit(main())
