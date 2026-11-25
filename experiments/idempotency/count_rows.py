"""Issue #36: count raw, staging, and warehouse rows for rerun/backfill evidence.

Run inside the Airflow container:

    python experiments/idempotency/count_rows.py \
        --date 2024-06-10 --label rerun-1 \
        --output experiments/idempotency/counts.csv

    python experiments/idempotency/count_rows.py \
        --start 2024-05-01 --end 2024-05-31 --label backfill \
        --output experiments/idempotency/counts.csv
"""
import argparse
import csv
import datetime as dt
import os
from pathlib import Path

try:
    import duckdb
except ImportError:
    duckdb = None


WAREHOUSE = Path(os.getenv("WAREHOUSE_DIR", "/opt/warehouse")) / "pairlake.duckdb"


def configure_lake(con):
    con.execute("INSTALL httpfs")
    con.execute("LOAD httpfs")
    con.execute("SET s3_endpoint='minio:9000'")
    con.execute("SET s3_use_ssl=false")
    con.execute("SET s3_url_style='path'")
    con.execute("SET s3_access_key_id=?", [os.environ["MINIO_ROOT_USER"]])
    con.execute("SET s3_secret_access_key=?", [os.environ["MINIO_ROOT_PASSWORD"]])


def date_range(start, end):
    day = start
    while day <= end:
        yield day
        day += dt.timedelta(days=1)


def count_partition(con, glob, dt_column, day):
    if not con.execute(
        "SELECT count(*) FROM glob(?)",
        [glob],
    ).fetchone()[0]:
        return 0, 0
    rows = con.execute(
        f"SELECT count(*), count(distinct (ticker, trade_date)) "
        f"FROM read_parquet('{glob}', hive_partitioning=true) "
        f"WHERE {dt_column}=?",
        [day],
    ).fetchone()
    return int(rows[0]), int(rows[1])


def count_raw(con, day):
    glob = f"s3a://lake/raw/prices/source=yfinance/dt={day.isoformat()}/*.parquet"
    try:
        result = con.execute(
            "SELECT count(*), count(distinct (ticker, trade_date)) "
            "FROM read_parquet(?, hive_partitioning=false)",
            [glob],
        ).fetchone()
        return int(result[0]), int(result[1])
    except (duckdb.IOException if duckdb is not None else Exception):
        return 0, 0


def count_staging(con, variant, day):
    glob = (
        f"s3a://lake/processed/prices/variant_id={variant}/"
        f"dt={day.isoformat()}/*.parquet"
    )
    try:
        result = con.execute(
            "SELECT count(*), count(distinct (ticker, trade_date)) "
            "FROM read_parquet(?, hive_partitioning=false)",
            [glob],
        ).fetchone()
        return int(result[0]), int(result[1])
    except duckdb.IOException:
        return 0, 0


def count_warehouse(con, variant, day):
    if not WAREHOUSE.exists():
        raise FileNotFoundError(str(WAREHOUSE))
    wh = duckdb.connect(str(WAREHOUSE), read_only=True)
    try:
        row = wh.execute(
            """
            SELECT count(*),
                   count(distinct (variant_key, security_key, date_key))
            FROM fact_daily_price
            JOIN dim_variant USING (variant_key)
            WHERE variant_id=? AND date_key=?
            """,
            [variant, int(day.strftime("%Y%m%d"))],
        ).fetchone()
        return int(row[0]), int(row[1])
    finally:
        wh.close()


def collect(variant, start, end, label):
    con = duckdb.connect()
    configure_lake(con)
    try:
        rows = []
        for day in date_range(start, end):
            raw_count, raw_distinct = count_raw(con, day)
            staging_count, staging_distinct = count_staging(con, variant, day)
            warehouse_count, warehouse_distinct = count_warehouse(con, variant, day)
            rows.append({
                "label": label,
                "variant": variant,
                "logical_date": day.isoformat(),
                "raw_rows": raw_count,
                "raw_distinct_ticker_date": raw_distinct,
                "raw_duplicate_rows": raw_count - raw_distinct,
                "staging_rows": staging_count,
                "staging_distinct_ticker_date": staging_distinct,
                "staging_duplicate_rows": staging_count - staging_distinct,
                "warehouse_rows": warehouse_count,
                "warehouse_distinct_variant_security_date": warehouse_distinct,
                "warehouse_duplicate_rows": warehouse_count - warehouse_distinct,
            })
        return rows
    finally:
        con.close()


def append_csv(path, rows):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fieldnames = list(rows[0].keys()) if rows else [
        "label", "variant", "logical_date", "raw_rows",
        "raw_distinct_ticker_date", "raw_duplicate_rows",
        "staging_rows", "staging_distinct_ticker_date",
        "staging_duplicate_rows", "warehouse_rows",
        "warehouse_distinct_variant_security_date",
        "warehouse_duplicate_rows",
    ]
    write_header = not path.exists()
    with path.open("a", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        if write_header:
            writer.writeheader()
        writer.writerows(rows)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--date", type=dt.date.fromisoformat)
    parser.add_argument("--start", type=dt.date.fromisoformat)
    parser.add_argument("--end", type=dt.date.fromisoformat)
    parser.add_argument("--variant", default="yf_raw_survivors")
    parser.add_argument("--label", default="run")
    parser.add_argument("--output", default="experiments/idempotency/counts.csv")
    args = parser.parse_args(argv)

    if args.date:
        start = end = args.date
    else:
        if not args.start or not args.end:
            parser.error("provide --date or both --start and --end")
        start, end = args.start, args.end
    if start > end:
        parser.error("--start must not be after --end")

    rows = collect(args.variant, start, end, args.label)
    append_csv(args.output, rows)
    for row in rows:
        print(
            f"{row['label']} {row['logical_date']} "
            f"raw={row['raw_rows']} "
            f"staging={row['staging_rows']} "
            f"warehouse={row['warehouse_rows']} "
            f"duplicates(raw/staging/warehouse)="
            f"{row['raw_duplicate_rows']}/"
            f"{row['staging_duplicate_rows']}/"
            f"{row['warehouse_duplicate_rows']}"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
