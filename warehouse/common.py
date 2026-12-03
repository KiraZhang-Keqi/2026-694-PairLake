"""Shared helpers for the warehouse jobs (#32, #33, #34, #44).

The DuckDB file lives on the shared `warehouse` volume (#15): Airflow writes, Streamlit reads.
Path: $WAREHOUSE_DB, else $WAREHOUSE_DIR/pairlake.duckdb (default /opt/warehouse/pairlake.duckdb).
"""
import os
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parents[1]

DDL = ROOT / "warehouse" / "ddl.sql"
LAKE = "s3://lake"


def db_path():
    return os.getenv("WAREHOUSE_DB") or os.path.join(os.getenv("WAREHOUSE_DIR", "/opt/warehouse"), "pairlake.duckdb")


def connect(path=None, s3=True):
    """Read-write connection to the warehouse file; with s3=True it can read_parquet('s3://lake/...')."""
    con = duckdb.connect(str(path or db_path()))
    if s3:
        con.execute("LOAD httpfs")
        host = os.getenv("MINIO_ENDPOINT", "http://minio:9000").split("://")[-1]
        con.execute(f"""CREATE OR REPLACE SECRET minio (TYPE S3,
                        KEY_ID '{os.environ["MINIO_ROOT_USER"]}', SECRET '{os.environ["MINIO_ROOT_PASSWORD"]}',
                        ENDPOINT '{host}', URL_STYLE 'path', USE_SSL false, REGION 'us-east-1')""")
    return con


def apply_ddl(con):
    con.execute(DDL.read_text())


def lake_files(con, pattern):
    """Files matching an s3 glob ([] if none); DuckDB's read_parquet raises on an empty glob."""
    return [r[0] for r in con.execute("SELECT file FROM glob(?)", [pattern]).fetchall()]


def daily_position_state(con, variant_id, state_date):
    """Read a completed daily state, rejecting missing or inconsistent snapshots."""
    snapshot = con.execute("""
        SELECT s.variant_key, s.open_count, s.run_id
        FROM daily_position_snapshots s JOIN dim_variant v USING (variant_key)
        WHERE v.variant_id = ? AND s.state_date = ?
    """, [variant_id, state_date]).fetchone()
    if snapshot is None:
        raise ValueError(f"daily position snapshot missing for {variant_id} on {state_date}")
    variant_key, count, run_id = snapshot
    states = con.execute("""
        SELECT pair_id, param_set_id, position, model_formation_start, model_formation_end,
               model_hedge_ratio, price_a, price_b
        FROM daily_position_state WHERE variant_key = ? AND state_date = ?
        ORDER BY pair_id, param_set_id
    """, [variant_key, state_date]).fetchall()
    date_key = int(str(state_date).replace("-", ""))
    mismatch = con.execute("""
        SELECT count(*) FROM (
            (SELECT pair_id, param_set_id, position, price_a, price_b
             FROM daily_position_state WHERE variant_key = ? AND state_date = ?
             EXCEPT
             SELECT pair_id, param_set_id, position, price_a, price_b
             FROM fact_signal WHERE variant_key = ? AND date_key = ? AND position <> 0)
            UNION ALL
            (SELECT pair_id, param_set_id, position, price_a, price_b
             FROM fact_signal WHERE variant_key = ? AND date_key = ? AND position <> 0
             EXCEPT
             SELECT pair_id, param_set_id, position, price_a, price_b
             FROM daily_position_state WHERE variant_key = ? AND state_date = ?)
        )
    """, [variant_key, state_date, variant_key, date_key,
          variant_key, date_key, variant_key, state_date]).fetchone()[0]
    stale = con.execute("""
        SELECT count(*) FROM fact_signal
        WHERE variant_key = ? AND date_key = ? AND run_id <> ?
    """, [variant_key, date_key, run_id]).fetchone()[0]
    invalid_model = con.execute("""
        SELECT count(*) FROM daily_position_state
        WHERE variant_key = ? AND state_date = ?
          AND (position NOT IN (-1, 1)
               OR model_formation_start > model_formation_end
               OR model_formation_end >= state_date
               OR NOT isfinite(model_hedge_ratio)
               OR NOT isfinite(price_a) OR NOT isfinite(price_b)
               OR price_a <= 0 OR price_b <= 0)
    """, [variant_key, state_date]).fetchone()[0]
    if len(states) != count or mismatch or stale or invalid_model:
        raise ValueError(f"daily position snapshot inconsistent for {variant_id} on {state_date}")
    return run_id, states


def latest_daily_position_state(con, variant_id, window_start):
    """Return the snapshot immediately preceding the recomputation window."""
    import datetime as dt

    start = dt.date.fromisoformat(str(window_start))
    previous = con.execute(
        "SELECT max(date) FROM dim_date WHERE is_trading_day AND date < ?", [start]
    ).fetchone()[0]
    if previous is None:
        raise ValueError(f"previous trading date missing before {start}")
    calendar_count, start_is_trading = con.execute("""
        SELECT count(*), count(*) FILTER (WHERE date = ? AND is_trading_day)
        FROM dim_date WHERE date BETWEEN ? AND ?
    """, [start, previous, start]).fetchone()
    if calendar_count != (start - previous).days + 1 or start_is_trading != 1:
        raise ValueError(f"incomplete trading calendar before {start}")
    latest = con.execute("""
        SELECT max(s.state_date)
        FROM daily_position_snapshots s JOIN dim_variant v USING (variant_key)
        WHERE v.variant_id = ? AND s.state_date < ?
    """, [variant_id, start]).fetchone()[0]
    if latest != previous:
        raise ValueError(
            f"daily position snapshot missing for {variant_id} on previous trading date {previous}"
        )
    run_id, states = daily_position_state(con, variant_id, latest)
    return latest, run_id, states


def latest_snapshot(con, dataset, as_of=None):
    """Rows of the latest dt= partition per source of a raw snapshot dataset (securities, ticker_changes),
    at or before as_of when specified; None if the dataset has no files."""
    import datetime as dt
    import re

    pattern = f"{LAKE}/raw/{dataset}/source=*/dt=*/*.parquet"
    files = lake_files(con, pattern)
    if not files:
        return None
    if as_of is not None:
        partitions = [re.search(
            r"[/\\]source=([^/\\]+)[/\\]dt=(\d{4}-\d{2}-\d{2})[/\\]", path
        ) for path in files]
        if any(match is None for match in partitions):
            raise ValueError(f"invalid snapshot partition path in {dataset}")
        all_sources = {match.group(1) for match in partitions}
        eligible = [(path, match) for path, match in zip(files, partitions)
                    if dt.date.fromisoformat(match.group(2)) <= as_of]
        files = [path for path, _ in eligible]
        if not files:
            raise ValueError(f"no {dataset} snapshot available on or before {as_of}")
        missing = all_sources - {match.group(1) for _, match in eligible}
        if missing:
            raise ValueError(f"no {dataset} snapshot on or before {as_of} for sources: {', '.join(sorted(missing))}")
    return con.execute("""
        SELECT * EXCLUDE (dt) FROM read_parquet(?, hive_partitioning = true)
        QUALIFY dt = max(dt) OVER (PARTITION BY source)""", [files]).df()
