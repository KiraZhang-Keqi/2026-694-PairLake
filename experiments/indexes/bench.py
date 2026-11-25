"""PostgreSQL index benchmark using a copy of the warehouse's physical keys.

Each run creates a uniquely named PostgreSQL schema and a new results directory.
It never drops schemas or overwrites results from an earlier run.
"""
import argparse
import csv
import json
import os
import re
import statistics
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

import psycopg2
from psycopg2.extras import execute_values

HERE = Path(__file__).resolve().parent

TABLES_PG = """
CREATE TABLE dim_sector (
    sector_key INTEGER PRIMARY KEY, sector_name VARCHAR NOT NULL UNIQUE
);
CREATE TABLE dim_security (
    security_key INTEGER PRIMARY KEY, security_id VARCHAR NOT NULL, ticker VARCHAR NOT NULL,
    sector_key INTEGER,
    valid_from DATE NOT NULL, valid_to DATE NOT NULL
);
CREATE TABLE dim_date (
    date_key INTEGER PRIMARY KEY, date DATE NOT NULL, year INTEGER NOT NULL, month INTEGER NOT NULL
);
CREATE TABLE fact_daily_price (
    variant_key INTEGER NOT NULL, security_key INTEGER NOT NULL, date_key INTEGER NOT NULL,
    source_ticker VARCHAR NOT NULL, open DOUBLE PRECISION, high DOUBLE PRECISION, low DOUBLE PRECISION,
    close DOUBLE PRECISION, adj_close DOUBLE PRECISION, volume BIGINT, split_factor DOUBLE PRECISION,
    ret_1d DOUBLE PRECISION, is_filled BOOLEAN NOT NULL, run_id VARCHAR NOT NULL,
    PRIMARY KEY (variant_key, security_key, date_key)
);
"""

SECTORS = [
    "Communication Services", "Consumer Discretionary", "Consumer Staples", "Energy", "Financials",
    "Health Care", "Industrials", "Materials", "Real Estate", "Technology", "Utilities",
]


def create_benchmark_schema(cur, schema):
    """Create only a fresh, script-generated schema; fail if it already exists."""
    if not re.fullmatch(r"index_bench_[0-9a-f]{32}", schema):
        raise ValueError("Invalid benchmark schema name")
    cur.execute(f'CREATE SCHEMA "{schema}"')
    cur.execute(f'SET search_path TO "{schema}"')
    cur.execute(TABLES_PG)


def build_synthetic_pg(con, securities, years, variants, seed):
    cur = con.cursor()
    cur.execute("SELECT setseed(%s)", (seed,))
    cur.execute("""
        INSERT INTO dim_sector (sector_key, sector_name)
        SELECT ordinal::integer, sector FROM unnest(%s::text[]) WITH ORDINALITY AS t(sector, ordinal)
    """, (SECTORS,))
    cur.execute("""
        INSERT INTO dim_security (security_key, security_id, ticker, sector_key, valid_from, valid_to)
        SELECT i, 'T' || i::text, 'S' || lpad(i::text, 5, '0'),
               ((i - 1) %% %s) + 1, DATE '1900-01-01', DATE '9999-12-31'
        FROM generate_series(1, %s) AS t(i)
    """, (len(SECTORS), securities))
    cur.execute("""
        INSERT INTO dim_date (date_key, date, year, month)
        SELECT to_char(d, 'YYYYMMDD')::integer, d::date,
               extract(year FROM d)::integer, extract(month FROM d)::integer
        FROM generate_series(DATE '2024-01-01' - interval '1 year' * %s,
                             DATE '2024-01-01', interval '1 day') AS d
        WHERE extract(dow FROM d) BETWEEN 1 AND 5
    """, (years,))
    cur.execute("""
        WITH base AS (
            SELECT v::integer AS v, s::integer AS s, d.date_key,
                   20 + (s::integer %% 180) AS base_price, random() AS u
            FROM generate_series(1, %s) v,
                 generate_series(1, %s) s, dim_date d
        )
        INSERT INTO fact_daily_price
            (variant_key, security_key, date_key, source_ticker, open, high, low, close,
             adj_close, volume, split_factor, ret_1d, is_filled, run_id)
        SELECT v, s, date_key, 'S' || lpad(s::text, 5, '0'),
               base_price * 0.98, base_price * 1.02, base_price * 0.97, base_price, base_price,
               (100000 + u * 5000000)::bigint, 1.0, (random() - 0.5) * 0.04, u < 0.002, 'bench'
        FROM base
    """, (variants, securities))
    con.commit()


def select_warehouse_variant(duck, requested):
    """Resolve a populated variant by ID; never silently choose among several."""
    variants = duck.execute("""
        SELECT f.variant_key, v.variant_id, count(*)
        FROM fact_daily_price f LEFT JOIN dim_variant v ON v.variant_key = f.variant_key
        GROUP BY f.variant_key, v.variant_id ORDER BY f.variant_key
    """).fetchall()
    if any(variant_id is None for _, variant_id, _ in variants):
        raise ValueError("Warehouse contains fact rows with an unresolved variant key")
    if not variants:
        raise ValueError("Warehouse fact_daily_price is empty")
    if requested is None and len(variants) != 1:
        names = ", ".join(variant_id for _, variant_id, _ in variants)
        raise ValueError(f"Multiple populated variants ({names}); specify --variant")
    matches = [row for row in variants if requested is None or row[1] == requested]
    if not matches:
        names = ", ".join(variant_id for _, variant_id, _ in variants)
        raise ValueError(f"Variant {requested!r} has no fact rows; populated variants: {names}")
    return matches[0]


def validate_warehouse_keys(duck, variant_key):
    """Reject missing or inconsistent dimensions before creating PostgreSQL objects."""
    invalid = duck.execute("""
        SELECT count(*)
        FROM fact_daily_price f
        LEFT JOIN dim_security s ON s.security_key = f.security_key
        LEFT JOIN dim_date d ON d.date_key = f.date_key
        LEFT JOIN dim_sector x ON x.sector_key = s.sector_key
        WHERE f.variant_key = ?
          AND (s.security_key IS NULL OR d.date_key IS NULL
               OR (s.sector_key IS NOT NULL AND x.sector_key IS NULL)
               OR d.date NOT BETWEEN s.valid_from AND s.valid_to
               OR d.date_key != CAST(strftime(d.date, '%Y%m%d') AS INTEGER))
    """, [variant_key]).fetchone()[0]
    if invalid:
        raise ValueError(f"Warehouse has {invalid} fact rows with invalid dimension or as-of-date keys")


def build_from_warehouse_pg(con, duck, variant_key, expected_rows):
    """Copy the selected variant and dimensions from the read-only DuckDB snapshot."""
    cur = con.cursor()
    tables = [
        ("dim_sector", "SELECT sector_key, sector_name FROM dim_sector"),
        ("dim_security", """
            SELECT security_key, security_id, ticker, sector_key, valid_from, valid_to
            FROM dim_security
        """),
        ("dim_date", "SELECT date_key, date, year, month FROM dim_date"),
        ("fact_daily_price", """
            SELECT variant_key, security_key, date_key, source_ticker, open, high, low, close,
                   adj_close, volume, split_factor, ret_1d, is_filled, run_id
            FROM fact_daily_price WHERE variant_key = ?
            ORDER BY date_key, security_key
        """),
    ]
    for table, query in tables:
        reader = duck.execute(query, [variant_key] if table == "fact_daily_price" else [])
        copied = 0
        while True:
            batch = reader.fetchmany(10000)
            if not batch:
                break
            execute_values(cur, f"INSERT INTO {table} VALUES %s", batch)
            copied += len(batch)
        if table == "fact_daily_price" and copied != expected_rows:
            raise ValueError(f"Expected {expected_rows} fact rows but copied {copied}")
    con.commit()


def date_bounds(dates, days):
    """Choose inclusive keys from observed dimension dates within a calendar-day window."""
    if not dates or days < 1:
        raise ValueError("A nonempty date dimension and positive window are required")
    ordered = sorted(dates, key=lambda row: row[1])
    start_key, start_date = ordered[0]
    end_date = start_date + timedelta(days=days - 1)
    end_key = max((row for row in ordered if row[1] <= end_date), key=lambda row: row[1])[0]
    return start_key, end_key


def get_queries(ticker, variant, point_key, range_bounds, join_bounds):
    """Queries use warehouse keys and resolve the point lookup as of its trade date."""
    return [
        ("Q1_point", "Point lookup by ticker and trade date", """
            SELECT f.variant_key, d.date, s.ticker, f.close
            FROM fact_daily_price f
            JOIN dim_date d ON d.date_key = f.date_key
            JOIN dim_security s ON s.security_key = f.security_key
            WHERE f.variant_key = %s AND f.date_key = %s AND s.ticker = %s
              AND d.date BETWEEN s.valid_from AND s.valid_to
        """, (variant, point_key, ticker)),
        ("Q2_range", "Date range aggregation across securities", """
            SELECT security_key, sum(volume) AS total_vol, avg(close) AS avg_close
            FROM fact_daily_price WHERE variant_key = %s AND date_key BETWEEN %s AND %s
            GROUP BY security_key ORDER BY total_vol DESC LIMIT 20
        """, (variant, *range_bounds)),
        ("Q3_join", "Date range joined to security dimension", """
            SELECT d.date, s.ticker, f.close, x.sector_name
            FROM fact_daily_price f
            JOIN dim_date d ON d.date_key = f.date_key
            JOIN dim_security s ON s.security_key = f.security_key
            LEFT JOIN dim_sector x ON x.sector_key = s.sector_key
            WHERE f.variant_key = %s AND f.date_key BETWEEN %s AND %s
              AND d.date BETWEEN s.valid_from AND s.valid_to
            ORDER BY d.date, s.ticker LIMIT 1000
        """, (variant, *join_bounds)),
    ]


def run_phase(con, queries, runs):
    cur = con.cursor()
    results, plans = {}, {}
    for qid, name, query, params in queries:
        cur.execute("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + query, params)
        plans[qid] = cur.fetchone()[0]
        cur.execute(query, params)
        if not cur.fetchall():
            raise ValueError(f"{qid} returned no rows; check the sample and dimension keys")
        times = []
        for _ in range(runs):
            start = time.perf_counter()
            cur.execute(query, params)
            cur.fetchall()
            times.append((time.perf_counter() - start) * 1000)
        results[qid] = statistics.median(times)
        print(f"{qid}: {results[qid]:.2f} ms ({name})")
    return results, plans


def pg_connect():
    return psycopg2.connect(
        host=os.getenv("META_DB_HOST", "postgres"),
        port=int(os.getenv("META_DB_PORT", "5432")),
        dbname=os.environ.get("POSTGRES_DB", "pairlake"),
        user=os.environ.get("POSTGRES_USER", "pairlake"),
        password=os.environ.get("POSTGRES_PASSWORD", "pairlake_pw"),
    )


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--source", choices=["synthetic", "warehouse"], default="synthetic")
    ap.add_argument("--variant", help="populated warehouse variant ID; required when several have data")
    ap.add_argument("--securities", type=int, default=2000)
    ap.add_argument("--years", type=int, default=10)
    ap.add_argument("--variants", type=int, default=2)
    ap.add_argument("--runs", type=int, default=3)
    ap.add_argument("--seed", type=float, default=0.42)
    ap.add_argument("--output", type=Path, help="new output directory; must not already exist")
    args = ap.parse_args()
    if min(args.securities, args.years, args.variants, args.runs) < 1 or not -1 <= args.seed <= 1:
        ap.error("securities, years, variants and runs must be positive; seed must be between -1 and 1")
    if args.source != "warehouse" and args.variant:
        ap.error("--variant requires --source warehouse")

    if args.source == "warehouse":
        import duckdb

        warehouse_path = Path(os.getenv("WAREHOUSE_DB") or
                              Path(os.getenv("WAREHOUSE_DIR", "/opt/warehouse")) / "pairlake.duckdb")
        duck = duckdb.connect(str(warehouse_path), read_only=True)
        try:
            duck.execute("BEGIN TRANSACTION")
            variant = select_warehouse_variant(duck, args.variant)
            validate_warehouse_keys(duck, variant[0])
            run_benchmark(args, duck, variant, warehouse_path)
        finally:
            duck.close()
    else:
        run_benchmark(args, None, None, None)


def run_benchmark(args, duck, variant, warehouse_path):
    run_id = uuid.uuid4().hex
    schema = f"index_bench_{run_id}"
    out = args.output or HERE / "results" / f"run_{run_id}"
    out.mkdir(parents=True, exist_ok=False)

    pg = pg_connect()
    try:
        cur = pg.cursor()
        create_benchmark_schema(cur, schema)
        pg.commit()
        print(f"Using new PostgreSQL schema {schema}; it will not be dropped.")
        start = time.perf_counter()
        if args.source == "synthetic":
            build_synthetic_pg(pg, args.securities, args.years, args.variants, args.seed)
            cur.execute("SELECT min(variant_key) FROM fact_daily_price")
            variant_key = cur.fetchone()[0]
            variant_id = None
        else:
            variant_key, variant_id, expected_rows = variant
            build_from_warehouse_pg(pg, duck, variant_key, expected_rows)
            duck.close()
        load_seconds = time.perf_counter() - start

        cur.execute("SELECT count(*), count(DISTINCT security_key), count(DISTINCT date_key) FROM fact_daily_price")
        rows, securities, n_dates = cur.fetchone()
        if not rows:
            raise ValueError("No fact rows were loaded")
        cur.execute("SELECT count(*) FROM fact_daily_price WHERE variant_key = %s", (variant_key,))
        selected_rows = cur.fetchone()[0]
        if args.source == "warehouse" and selected_rows != expected_rows:
            raise ValueError(f"Expected {expected_rows} PostgreSQL rows but found {selected_rows}")
        cur.execute("""
            SELECT s.ticker, f.variant_key, f.date_key
            FROM fact_daily_price f
            JOIN dim_date d ON d.date_key = f.date_key
            JOIN dim_security s ON s.security_key = f.security_key
            WHERE f.variant_key = %s AND d.date BETWEEN s.valid_from AND s.valid_to
            ORDER BY d.date, f.security_key, f.variant_key LIMIT 1
        """, (variant_key,))
        sample = cur.fetchone()
        if not sample:
            raise ValueError("No fact row resolves to a security valid on its date")
        cur.execute("""
            SELECT DISTINCT d.date_key, d.date
            FROM fact_daily_price f JOIN dim_date d ON d.date_key = f.date_key
            WHERE f.variant_key = %s ORDER BY d.date
        """, (variant_key,))
        dates = cur.fetchall()
        range_bounds, join_bounds = date_bounds(dates, 30), date_bounds(dates, 60)
        queries = get_queries(*sample, range_bounds, join_bounds)
        for table in ("dim_sector", "dim_security", "dim_date", "fact_daily_price"):
            cur.execute(f"ANALYZE {table}")
        pg.commit()

        print("Baseline (primary-key indexes remain):")
        before, plans_before = run_phase(pg, queries, args.runs)
        cur.execute("CREATE INDEX idx_fact_security_date ON fact_daily_price (security_key, date_key)")
        cur.execute("CREATE INDEX idx_fact_date ON fact_daily_price (date_key)")
        cur.execute("ANALYZE fact_daily_price")
        pg.commit()
        print("With secondary indexes:")
        after, plans_after = run_phase(pg, queries, args.runs)

        cur.execute("SELECT version(), current_setting('shared_buffers'), current_setting('work_mem'), "
                    "current_setting('max_parallel_workers_per_gather')")
        version, buffers, work_mem, parallel = cur.fetchone()
        cur.execute("SELECT pg_relation_size('fact_daily_price'), pg_indexes_size('fact_daily_price'), "
                    "pg_total_relation_size('fact_daily_price')")
        heap_bytes, index_bytes, total_bytes = cur.fetchone()
        env = {
            "run_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "source": args.source, "rows": rows, "securities": securities, "dates": n_dates,
            "runs": args.runs, "params": vars(args), "schema": schema,
            "variant_key": variant_key, "variant_id": variant_id,
            "variant_rows": selected_rows,
            "variant_start_date": dates[0][1].isoformat(), "variant_end_date": dates[-1][1].isoformat(),
            "warehouse_path": str(warehouse_path) if warehouse_path else None,
            "pg_fact_heap_bytes": heap_bytes, "pg_fact_indexes_bytes": index_bytes,
            "pg_fact_total_bytes": total_bytes,
            "postgresql": version, "pg_shared_buffers": buffers, "pg_work_mem": work_mem,
            "pg_max_parallel_workers_per_gather": parallel, "cpu_count": os.cpu_count(),
            "cpu_count_scope": "benchmark client; may not reflect the container CPU quota",
            "load_seconds": round(load_seconds, 1),
        }
        comparison = []
        for qid, name, _, _ in queries:
            comparison.append({"query_id": qid, "query_name": name,
                               "no_index_ms": round(before[qid], 2),
                               "with_index_ms": round(after[qid], 2),
                               "speedup": round(before[qid] / after[qid], 2)})
        write_results(out, env, comparison, plans_before, plans_after, queries, cur)
        print(f"Results written to {out}")
    finally:
        pg.close()


def write_results(out, env, comparison, plans_before, plans_after, queries, cur):
    with (out / "results.csv").open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=comparison[0].keys())
        writer.writeheader()
        writer.writerows(comparison)
    for name, value in (("env.json", env), ("plans_no_index.json", plans_before),
                        ("plans_with_index.json", plans_after)):
        (out / name).write_text(json.dumps(value, indent=2, default=str) + "\n", encoding="utf-8")
    lines = [
        "# PostgreSQL index benchmark", "",
        f"Source: {env['source']}; rows: {env['rows']:,}; schema: `{env['schema']}`.",
        f"Selected variant: {env['variant_id'] or '(synthetic)'} (key {env['variant_key']}); "
        f"rows: {env['variant_rows']:,}; dates: {env['variant_start_date']} to {env['variant_end_date']}.",
        f"PostgreSQL fact storage after indexing: {env['pg_fact_total_bytes']} bytes.",
        "Baseline retains the warehouse primary key; the second phase adds secondary indexes",
        "on `(security_key, date_key)` and `(date_key)`, not `(ticker, trade_date)`.", "",
        "| Query | Baseline ms | Indexed ms | Speedup |", "|---|---:|---:|---:|",
    ]
    for row in comparison:
        lines.append(f"| {row['query_id']} | {row['no_index_ms']} | {row['with_index_ms']} | {row['speedup']}x |")
    for qid, _, query, params in queries:
        lines.extend(["", f"## {qid}", "```sql", cur.mogrify(query, params).decode().strip(), "```"])
    (out / "summary.md").write_text("\n".join(lines) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
