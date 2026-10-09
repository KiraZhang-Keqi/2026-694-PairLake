"""#17: end-to-end connectivity check. Prints one OK/FAIL line per component.

Run:  make check   (or the `healthcheck` DAG in Airflow)
"""
import os
import sys
import traceback

USER = os.environ["MINIO_ROOT_USER"]
PASSWORD = os.environ["MINIO_ROOT_PASSWORD"]
ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
TMP_PATH = "lake/tmp/healthcheck"
WAREHOUSE_DIR = os.getenv("WAREHOUSE_DIR", "/opt/warehouse")


def check_postgres():
    import psycopg2

    conn = psycopg2.connect(
        host="postgres",
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
    )
    with conn, conn.cursor() as cur:
        cur.execute("SELECT 1")
        assert cur.fetchone()[0] == 1
    conn.close()
    return "SELECT 1"


def check_minio():
    import s3fs

    fs = s3fs.S3FileSystem(key=USER, secret=PASSWORD, client_kwargs={"endpoint_url": ENDPOINT})
    buckets = [b.rstrip("/") for b in fs.ls("")]
    assert "lake" in buckets, f"bucket 'lake' not found, got {buckets}"
    return f"buckets: {buckets}"


def check_spark():
    from spark_jobs.common.spark import get_spark

    spark = get_spark("healthcheck")
    path = f"s3a://{TMP_PATH}/"
    spark.range(100).write.mode("overwrite").parquet(path)
    n = spark.read.parquet(path).count()
    spark.stop()
    assert n == 100, f"expected 100 rows, got {n}"
    return f"wrote/read {n} rows at {path}"


def check_duckdb():
    import duckdb

    host = ENDPOINT.replace("http://", "").replace("https://", "")
    # file on the shared `warehouse` volume (#15) proves Airflow can write where Streamlit reads
    con = duckdb.connect(os.path.join(WAREHOUSE_DIR, "healthcheck.duckdb"))
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute(
        f"""CREATE SECRET minio (TYPE S3, KEY_ID '{USER}', SECRET '{PASSWORD}',
            ENDPOINT '{host}', URL_STYLE 'path', USE_SSL false, REGION 'us-east-1')"""
    )
    n = con.execute(f"SELECT count(*) FROM read_parquet('s3://{TMP_PATH}/*.parquet')").fetchone()[0]
    assert n == 100, f"expected 100 rows, got {n}"
    return f"read {n} rows from s3://{TMP_PATH}/"


CHECKS = [  # order matters: DuckDB reads the file Spark writes
    ("Postgres", check_postgres),
    ("MinIO", check_minio),
    ("Spark", check_spark),
    ("DuckDB", check_duckdb),
]

if __name__ == "__main__":
    failed = 0
    for name, fn in CHECKS:
        try:
            detail = fn()
            print(f"[OK]   {name:<9} {detail}", flush=True)
        except Exception as e:
            failed += 1
            print(f"[FAIL] {name:<9} {e}", flush=True)
            traceback.print_exc()
    print(f"\n{len(CHECKS) - failed}/{len(CHECKS)} OK")
    sys.exit(1 if failed else 0)
