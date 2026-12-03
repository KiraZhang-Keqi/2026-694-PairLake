"""Shared helpers for the warehouse jobs (#32, #33, #34, #44).

The DuckDB file lives on the shared `warehouse` volume (#15): Airflow writes, Streamlit reads.
Path: $WAREHOUSE_DB, else $WAREHOUSE_DIR/pairlake.duckdb (default /opt/warehouse/pairlake.duckdb).
"""
import os
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parents[1]

DDL = ROOT / "warehouse" / "ddl.sql"
LAKE = os.getenv("PAIRLAKE_LAKE_ROOT", "s3a://lake").rstrip("/").replace("s3a://", "s3://", 1)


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


def latest_snapshot(con, dataset):
    """Rows of the latest dt= partition per source of a raw snapshot dataset (securities, ticker_changes),
    as a DataFrame; None if the dataset has no files."""
    pattern = f"{LAKE}/raw/{dataset}/source=*/dt=*/*.parquet"
    if not lake_files(con, pattern):
        return None
    return con.execute(f"""
        SELECT * EXCLUDE (dt) FROM read_parquet('{pattern}', hive_partitioning = true)
        QUALIFY dt = max(dt) OVER (PARTITION BY source)""").df()
