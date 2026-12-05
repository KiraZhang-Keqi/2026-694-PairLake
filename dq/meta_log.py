"""#24: write runs, DQ check results and impact rows to the PostgreSQL meta schema.

Every job logs through this module (CONTRIBUTING: "log it through dq/meta_log.py"):

    from dq import meta_log
    run_id = meta_log.log_run_start("clean_prices", variant_id="yf_raw_survivors", logical_date="2024-06-10")
    ...
    meta_log.log_check(run_id, "staging.prices", "not_null", "critical", "quarantine", passed=False,
                       rows_checked=1000, rows_failed=3, ticker="NVDA", date_from=..., date_to=...)
    meta_log.log_run_end(run_id, rows_in=1000, rows_out=997, rows_quarantined=3, status="success")

run_id = <dag_id>.<task_id>.<logical_date>.<try> (docs/contracts/warehouse.md). Airflow passes its own
run_id; a manual CLI run uses dag_id "manual" and the next free try number.

Schema: warehouse/meta_ddl.sql (`make meta` applies it and registers the datasets).

    python -m dq.meta_log register    # upsert every contract dataset into meta.dataset_registry
    python -m dq.meta_log selftest    # insert + read back one run, one check, one impact row

Connection: host META_DB_HOST (default `postgres`, the compose service), port META_DB_PORT (default 5432
inside Docker; POSTGRES_PORT in .env is the *host* port), database/user/password from POSTGRES_* in infra/.env.
"""
import datetime as dt
import json
import os
import subprocess
import sys

import psycopg2
from psycopg2.extras import Json, execute_values

_conn = None

# Every dataset in docs/contracts/*.md: (dataset_id, layer, location, format, partition_cols, primary_key,
# price_basis, owner, contract_doc)
DATASETS = [
    ("raw.prices.yfinance", "raw", "s3://lake/raw/prices/source=yfinance/dt=*/", "parquet",
     ["source", "dt"], ["source", "ticker", "trade_date", "ingested_at"], "split_adjusted_at_ingest", "B",
     "docs/contracts/raw.md"),
    ("raw.prices.tiingo", "raw", "s3://lake/raw/prices/source=tiingo/dt=*/", "parquet",
     ["source", "dt"], ["source", "ticker", "trade_date", "ingested_at"], "unadjusted", "B",
     "docs/contracts/raw.md"),
    ("raw.securities.sec", "raw", "s3://lake/raw/securities/source=sec/dt=*/", "parquet",
     ["source", "dt"], ["source", "ticker", "ingested_at"], None, "B", "docs/contracts/raw.md"),
    ("raw.securities.manual", "raw", "s3://lake/raw/securities/source=manual/dt=*/", "parquet",
     ["source", "dt"], ["source", "ticker", "ingested_at"], None, "B", "docs/contracts/raw.md"),
    ("raw.corporate_actions.yfinance", "raw", "s3://lake/raw/corporate_actions/source=yfinance/dt=*/", "parquet",
     ["source", "dt"], ["source", "ticker", "ex_date", "action_type", "ingested_at"], None, "B",
     "docs/contracts/raw.md"),
    ("raw.ticker_changes.manual", "raw", "s3://lake/raw/ticker_changes/source=manual/dt=*/", "parquet",
     ["source", "dt"], ["old_ticker", "change_date", "ingested_at"], None, "B", "docs/contracts/raw.md"),
    ("staging.prices_clean", "staging", "s3://lake/processed/prices_clean/variant_id=*/dt=*/", "parquet",
     ["variant_id", "dt"], ["variant_id", "ticker", "trade_date"], None, "B", "docs/contracts/staging.md"),
    ("staging.prices", "staging", "s3://lake/processed/prices/variant_id=*/dt=*/", "parquet",
     ["variant_id", "dt"], ["variant_id", "ticker", "trade_date"], None, "B", "docs/contracts/staging.md"),
    ("staging.calendar", "staging", "s3://lake/processed/calendar/", "parquet",
     [], ["trade_date"], None, "B", "docs/contracts/staging.md"),
    ("staging.flags.big_moves", "staging", "s3://lake/processed/flags/big_moves/variant_id=*/dt=*/", "parquet",
     ["variant_id", "dt"], ["variant_id", "ticker", "trade_date"], None, "B", "docs/contracts/staging.md"),
    ("quarantine.raw", "quarantine", "s3://lake/quarantine/raw/<dataset>/source=*/dt=*/<check_name>/", "parquet",
     ["source", "dt"], None, None, "B", "docs/contracts/raw.md"),
    ("quarantine.staging", "quarantine", "s3://lake/quarantine/staging/variant_id=*/check=*/dt=*/", "parquet",
     ["variant_id", "check", "dt"], None, None, "B", "docs/contracts/staging.md"),
    ("curated.pair_funnel", "curated", "s3://lake/curated/pair_funnel/variant_id=*/", "parquet",
     ["variant_id"], ["variant_id", "pair_id", "formation_end"], None, "D", "docs/contracts/curated.md"),
    ("curated.pair_stats", "curated", "s3://lake/curated/pair_stats/variant_id=*/", "parquet",
     ["variant_id"], ["variant_id", "pair_id", "formation_end"], None, "D", "docs/contracts/curated.md"),
    ("curated.signals", "curated", "s3://lake/curated/signals/variant_id=*/", "parquet",
     ["variant_id"], ["variant_id", "pair_id", "param_set_id", "trade_date"], None, "D", "docs/contracts/curated.md"),
    ("curated.backtest", "curated", "s3://lake/curated/backtest/variant_id=*/", "parquet",
     ["variant_id"], ["variant_id", "pair_id", "param_set_id", "test_start"], None, "D", "docs/contracts/curated.md"),
    ("wh.dim_date", "warehouse", "duckdb:dim_date", "duckdb", None, ["date_key"], None, "C",
     "docs/contracts/warehouse.md"),
    ("wh.dim_sector", "warehouse", "duckdb:dim_sector", "duckdb", None, ["sector_key"], None, "C",
     "docs/contracts/warehouse.md"),
    ("wh.dim_security", "warehouse", "duckdb:dim_security", "duckdb", None, ["security_key"], None, "C",
     "docs/contracts/warehouse.md"),
    ("wh.dim_variant", "warehouse", "duckdb:dim_variant", "duckdb", None, ["variant_key"], None, "C",
     "docs/contracts/warehouse.md"),
    ("wh.fact_daily_price", "warehouse", "duckdb:fact_daily_price", "duckdb", None,
     ["variant_key", "security_key", "date_key"], None, "C", "docs/contracts/warehouse.md"),
    ("wh.fact_pair_funnel", "warehouse", "duckdb:fact_pair_funnel", "duckdb", None,
     ["variant_key", "pair_id", "formation_end_key"], None, "C", "docs/contracts/warehouse.md"),
    ("wh.fact_pair_stats", "warehouse", "duckdb:fact_pair_stats", "duckdb", None,
     ["variant_key", "pair_id", "formation_end_key"], None, "C", "docs/contracts/warehouse.md"),
    ("wh.fact_signal", "warehouse", "duckdb:fact_signal", "duckdb", None,
     ["variant_key", "pair_id", "param_set_id", "date_key"], None, "C", "docs/contracts/warehouse.md"),
    ("wh.fact_backtest_result", "warehouse", "duckdb:fact_backtest_result", "duckdb", None,
     ["variant_key", "pair_id", "param_set_id", "test_start_key"], None, "C", "docs/contracts/warehouse.md"),
]


def connect():
    """Shared autocommit connection (one per process)."""
    global _conn
    if _conn is None or _conn.closed:
        _conn = psycopg2.connect(
            host=os.getenv("META_DB_HOST", "postgres"),
            port=int(os.getenv("META_DB_PORT", "5432")),
            dbname=os.environ["POSTGRES_DB"],
            user=os.environ["POSTGRES_USER"],
            password=os.environ["POSTGRES_PASSWORD"],
        )
        _conn.autocommit = True
    return _conn


def _git_sha():
    if os.getenv("GIT_SHA"):
        return os.environ["GIT_SHA"]
    try:
        return subprocess.check_output(["git", "rev-parse", "--short", "HEAD"], stderr=subprocess.DEVNULL,
                                       text=True).strip()
    except (OSError, subprocess.CalledProcessError):
        return None


def _date(value):
    if value is None or str(value) in ("NaT", "nan", "None", "<NA>"):
        return None
    if isinstance(value, dt.datetime):
        return value.date()
    if isinstance(value, dt.date):
        return value
    return dt.date.fromisoformat(str(value)[:10])


def _plain(value):
    """numpy / pandas scalars -> Python scalars (psycopg2 cannot adapt numpy.int64)."""
    return value.item() if hasattr(value, "item") and not isinstance(value, (list, dict, str)) else value


def make_run_id(task_id, logical_date=None, dag_id="manual", try_number=None):
    """<dag_id>.<task_id>.<logical_date>.<try>; for manual runs the next free try number."""
    logical_date = _date(logical_date) or dt.datetime.now(dt.timezone.utc).date()
    prefix = f"{dag_id}.{task_id}.{logical_date.isoformat()}"
    if try_number is None:
        with connect().cursor() as cur:
            cur.execute("SELECT count(*) FROM meta.pipeline_runs WHERE run_id LIKE %s", (prefix + ".%",))
            try_number = cur.fetchone()[0] + 1
    return f"{prefix}.{try_number}"


def parse_run_id(run_id):
    """Split a run_id into (dag_id, task_id, logical_date, try); task_id may itself contain dots."""
    parts = run_id.split(".")
    if len(parts) < 4:
        raise ValueError(f"run_id must be <dag_id>.<task_id>.<logical_date>.<try>, got {run_id!r}")
    return parts[0], ".".join(parts[1:-2]), _date(parts[-2]), parts[-1]


def log_run_start(task_id=None, *, variant_id=None, logical_date=None, dag_id="manual", run_id=None):
    """Insert (or restart) a pipeline_runs row with status 'running' and return its run_id.

    Pass `run_id` when Airflow supplies it; otherwise one is built from dag_id/task_id/logical_date.
    Re-using an existing run_id (Airflow retry with the same id) resets that row.
    """
    if run_id:
        dag_id, parsed_task, parsed_date, _ = parse_run_id(run_id)
        task_id = task_id or parsed_task
        logical_date = logical_date or parsed_date
    else:
        if not task_id:
            raise ValueError("task_id or run_id is required")
        run_id = make_run_id(task_id, logical_date, dag_id)
    with connect().cursor() as cur:
        cur.execute(
            """INSERT INTO meta.pipeline_runs (run_id, dag_id, task_id, variant_id, logical_date, started_at,
                                               status, git_sha)
               VALUES (%s, %s, %s, %s, %s, now(), 'running', %s)
               ON CONFLICT (run_id) DO UPDATE SET
                   task_id = EXCLUDED.task_id,
                   started_at = now(), ended_at = NULL, status = 'running', variant_id = EXCLUDED.variant_id,
                   rows_in = NULL, rows_out = NULL, rows_quarantined = NULL, error = NULL,
                   git_sha = EXCLUDED.git_sha""",
            (run_id, dag_id, task_id, variant_id, _date(logical_date), _git_sha()),
        )
    return run_id


def record_final_failure(run_id, *, task_id, status, error=None, variant_id=None, logical_date=None,
                         dag_id="manual"):
    """Mark a task's last attempt failed/blocked (Airflow failure callback).

    If the job already logged this run_id as failed/blocked, its row (task name, rows,
    error) is kept as is. A row still 'running' (process killed) is closed. With no
    row at all (the task failed before logging) one is created under the Airflow task_id.
    """
    error = None if error is None else str(error)[:10000]
    with connect().cursor() as cur:
        cur.execute(
            """INSERT INTO meta.pipeline_runs (run_id, dag_id, task_id, variant_id, logical_date, started_at,
                                               ended_at, status, error, git_sha)
               VALUES (%s, %s, %s, %s, %s, now(), now(), %s, %s, %s)
               ON CONFLICT (run_id) DO UPDATE SET
                   ended_at = now(), status = EXCLUDED.status,
                   error = COALESCE(meta.pipeline_runs.error, EXCLUDED.error)
               WHERE meta.pipeline_runs.status NOT IN ('failed', 'blocked')""",
            (run_id, dag_id, task_id, variant_id, _date(logical_date), status, error, _git_sha()),
        )
    return run_id


def log_run_end(run_id, rows_in=None, rows_out=None, rows_quarantined=None, status="success", error=None):
    with connect().cursor() as cur:
        cur.execute(
            """UPDATE meta.pipeline_runs SET ended_at = now(), status = %s, rows_in = %s, rows_out = %s,
                      rows_quarantined = %s, error = %s
               WHERE run_id = %s""",
            (status, rows_in, rows_out, rows_quarantined, None if error is None else str(error)[:10000], run_id),
        )
        if cur.rowcount != 1:
            raise KeyError(f"run_id {run_id!r} not found in meta.pipeline_runs")


_CHECK_COLS = ("run_id", "variant_id", "dataset_id", "check_name", "severity", "action", "passed",
               "rows_checked", "rows_failed", "ticker", "date_from", "date_to", "detail", "quarantine_path")


def _check_row(r):
    detail = r.get("detail")
    return tuple(
        Json(detail, dumps=lambda o: json.dumps(o, default=str)) if c == "detail" and detail is not None
        else _date(r.get(c)) if c in ("date_from", "date_to")
        else _plain(r.get(c))
        for c in _CHECK_COLS
    )


def log_check(run_id, dataset_id, check_name, severity, action, passed, *, variant_id=None, rows_checked=None,
              rows_failed=None, ticker=None, date_from=None, date_to=None, detail=None, quarantine_path=None):
    """One dq_check_results row; returns result_id (= issue_id when passed is False)."""
    return log_checks([dict(run_id=run_id, dataset_id=dataset_id, check_name=check_name, severity=severity,
                            action=action, passed=passed, variant_id=variant_id, rows_checked=rows_checked,
                            rows_failed=rows_failed, ticker=ticker, date_from=date_from, date_to=date_to,
                            detail=detail, quarantine_path=quarantine_path)])[0]


def log_checks(rows):
    """Bulk insert of check rows (dicts with the log_check fields); returns result_ids in input order."""
    if not rows:
        return []
    with connect().cursor() as cur:
        ids = execute_values(
            cur,
            f"INSERT INTO meta.dq_check_results ({', '.join(_CHECK_COLS)}) VALUES %s RETURNING result_id",
            [_check_row(r) for r in rows],
            page_size=1000,
            fetch=True,
        )
    return [i[0] for i in ids]


def log_impact(issue_id, variant_id, pair_id, ticker, *, baseline_variant_id=None, overlap_days=None,
               stage_affected=None, stage_before=None, stage_after=None, sharpe_before=None, sharpe_after=None,
               verdict_changed=None, run_id=None):
    """One dq_issue_impact row (#69); returns impact_id."""
    with connect().cursor() as cur:
        cur.execute(
            """INSERT INTO meta.dq_issue_impact (issue_id, variant_id, baseline_variant_id, pair_id, ticker,
                   overlap_days, stage_affected, stage_before, stage_after, sharpe_before, sharpe_after,
                   verdict_changed, run_id)
               VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s) RETURNING impact_id""",
            (issue_id, variant_id, baseline_variant_id, pair_id, ticker, overlap_days, stage_affected,
             stage_before, stage_after, sharpe_before, sharpe_after, verdict_changed, run_id),
        )
        return cur.fetchone()[0]


def register_datasets(datasets=DATASETS):
    """Upsert the contract datasets into meta.dataset_registry; returns the number of rows."""
    with connect().cursor() as cur:
        execute_values(
            cur,
            """INSERT INTO meta.dataset_registry (dataset_id, layer, location, format, partition_cols, primary_key,
                                                  price_basis, owner, contract_doc)
               VALUES %s
               ON CONFLICT (dataset_id) DO UPDATE SET layer = EXCLUDED.layer, location = EXCLUDED.location,
                   format = EXCLUDED.format, partition_cols = EXCLUDED.partition_cols,
                   primary_key = EXCLUDED.primary_key, price_basis = EXCLUDED.price_basis,
                   owner = EXCLUDED.owner, contract_doc = EXCLUDED.contract_doc""",
            datasets,
        )
    return len(datasets)


def latest_run(task_id, variant_id=None, status="success"):
    """Most recent run of a task (optionally per variant) as a dict, or None."""
    with connect().cursor() as cur:
        cur.execute(
            """SELECT * FROM meta.pipeline_runs
               WHERE task_id = %s AND variant_id IS NOT DISTINCT FROM %s AND status = %s
               ORDER BY started_at DESC LIMIT 1""",
            (task_id, variant_id, status),
        )
        row = cur.fetchone()
        return dict(zip([d.name for d in cur.description], row)) if row else None


def _selftest():
    """#24 DoD: insert and read back one run, one check and one impact row (cleaned up afterwards)."""
    con = connect()
    register_datasets()
    with con.cursor() as cur:  # FK targets for the impact row; removed again below
        cur.execute("""INSERT INTO meta.data_variants (variant_id, source, cleaning_profile, universe_mode, gap_policy,
                           split_adjust, ticker_mapping, dq_exclusions, description, config_hash)
                       VALUES ('selftest_variant', 'yfinance', 'raw', 'survivors', 'none', false, false, false,
                               'meta_log selftest', 'selftest') ON CONFLICT DO NOTHING""")
    run_id = log_run_start("meta_log_selftest", variant_id="selftest_variant", logical_date="2024-06-10")
    result_id = log_check(run_id, "staging.prices", "price_jump", "major", "warn", False,
                          variant_id="selftest_variant", rows_checked=753, rows_failed=1, ticker="NVDA",
                          date_from="2024-06-10", date_to="2024-06-10",
                          detail={"ret_1d": -0.899, "split_on_day": True, "ratio": 10})
    impact_id = log_impact(result_id, "selftest_variant", "AMD:NVDA", "NVDA", overlap_days=1,
                           stage_affected="trading", verdict_changed=False, run_id=run_id)
    log_run_end(run_id, rows_in=753, rows_out=753, rows_quarantined=0, status="success")
    try:
        with con.cursor() as cur:
            cur.execute("SELECT run_id, status, rows_in, rows_out, ended_at IS NOT NULL FROM meta.pipeline_runs "
                        "WHERE run_id = %s", (run_id,))
            print("run   :", cur.fetchone())
            cur.execute("SELECT result_id, check_name, ticker, date_from, detail FROM meta.dq_check_results "
                        "WHERE result_id = %s", (result_id,))
            print("check :", cur.fetchone())
            cur.execute("SELECT impact_id, issue_id, pair_id, stage_affected FROM meta.dq_issue_impact "
                        "WHERE impact_id = %s", (impact_id,))
            print("impact:", cur.fetchone())
            cur.execute("SELECT count(*) FROM meta.dataset_registry")
            print("dataset_registry rows:", cur.fetchone()[0])
    finally:
        with con.cursor() as cur:
            cur.execute("DELETE FROM meta.dq_issue_impact WHERE impact_id = %s", (impact_id,))
            cur.execute("DELETE FROM meta.dq_check_results WHERE run_id = %s", (run_id,))
            cur.execute("DELETE FROM meta.pipeline_runs WHERE run_id = %s", (run_id,))
            cur.execute("DELETE FROM meta.data_variants WHERE variant_id = 'selftest_variant'")
    print("selftest OK")


if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else "selftest"
    if cmd == "register":
        print(f"registered {register_datasets()} datasets")
    elif cmd == "selftest":
        _selftest()
    else:
        sys.exit(f"unknown command {cmd!r}; use register | selftest")
