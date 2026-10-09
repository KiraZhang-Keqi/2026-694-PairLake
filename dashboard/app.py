"""#15 placeholder: proves Streamlit can query DuckDB locally and read Parquet from MinIO.

Real pages (issue inspector, pair audit trail, before/after) replace this in #47, #48, #70.
Open http://localhost:8501
"""
import os

import duckdb
import streamlit as st

WAREHOUSE_DIR = os.getenv("WAREHOUSE_DIR", "/opt/warehouse")
S3_GLOB = "s3://lake/tmp/**/*.parquet"


def connect() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    con.execute("LOAD httpfs;")
    host = os.getenv("MINIO_ENDPOINT", "http://minio:9000").split("://")[-1]
    con.execute(f"SET s3_endpoint='{host}';")
    con.execute("SET s3_url_style='path';")
    con.execute("SET s3_use_ssl=false;")
    con.execute("SET s3_region='us-east-1';")
    con.execute(f"SET s3_access_key_id='{os.environ['MINIO_ROOT_USER']}';")
    con.execute(f"SET s3_secret_access_key='{os.environ['MINIO_ROOT_PASSWORD']}';")
    return con


st.set_page_config(page_title="PairLake", layout="wide")
st.title("PairLake")
st.caption("Placeholder app (#15) — DuckDB + MinIO connectivity")

con = connect()

st.subheader("DuckDB")
st.write("`SELECT 42` →", con.execute("SELECT 42 AS answer").fetchone()[0])

st.subheader("MinIO via httpfs")
try:
    n = con.execute(f"SELECT count(*) FROM read_parquet('{S3_GLOB}')").fetchone()[0]
    st.success(f"read_parquet('{S3_GLOB}') → {n} rows")
except Exception as e:  # nothing written yet: run `make smoke` or `make check` first
    st.warning(f"No Parquet under s3://lake/tmp/ yet — run `make smoke` first.\n\n{e}")

st.subheader("Shared warehouse volume")
st.write(f"`{WAREHOUSE_DIR}` contents:", sorted(os.listdir(WAREHOUSE_DIR)) if os.path.isdir(WAREHOUSE_DIR) else "not mounted")
