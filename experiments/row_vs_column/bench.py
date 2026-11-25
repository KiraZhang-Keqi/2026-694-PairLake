"""#49 Benchmark: row store (PostgreSQL) vs. column store (DuckDB) on fact_daily_price.

Loads the same price table into both engines, runs the same analytical queries (warm-up + N timed runs, median),
and compares on-disk size. Writes results.csv, summary.md, chart.svg and env.json to results/.

    make bench-row-col                                  # synthetic table, default scale (~10M rows)
    make bench-row-col ARGS="--securities 500 --years 5" # smaller / faster
    make bench-row-col ARGS="--source warehouse"         # the real fact_daily_price, once #37 is loaded

Data
  synthetic  fact_daily_price-shaped rows (same columns and primary key as warehouse/ddl.sql), random-walk prices,
             generated in DuckDB with a fixed seed. Used until the full-universe backfill (#37) is in the warehouse.
  warehouse  fact_daily_price + dim_security/dim_sector/dim_date from $WAREHOUSE_DIR/pairlake.duckdb.

Both engines get the same three tables in a `bench` schema/file; PostgreSQL keeps the primary key the warehouse DDL
declares (variant_key, security_key, date_key) and is VACUUM ANALYZEd after the load. No other tuning on either side:
the point is the storage layout, not a tuned server. Index experiments are #51.
"""
import argparse
import csv
import io
import json
import os
import statistics
import time
from datetime import datetime, timezone
from pathlib import Path

import duckdb
import psycopg2

HERE = Path(__file__).resolve().parent
OUT = HERE / "results"
BENCH_DB = Path(os.getenv("WAREHOUSE_DIR", "/opt/warehouse")) / "bench_row_vs_column.duckdb"
WAREHOUSE_DB = Path(os.getenv("WAREHOUSE_DIR", "/opt/warehouse")) / "pairlake.duckdb"
SECTORS = ["Communication Services", "Consumer Discretionary", "Consumer Staples", "Energy", "Financials",
           "Health Care", "Industrials", "Materials", "Real Estate", "Technology", "Utilities"]

TABLES_PG = """
DROP SCHEMA IF EXISTS bench CASCADE;
CREATE SCHEMA bench;
CREATE TABLE bench.dim_security (security_key INTEGER PRIMARY KEY, ticker VARCHAR NOT NULL, sector VARCHAR);
CREATE TABLE bench.dim_date (date_key INTEGER PRIMARY KEY, date DATE NOT NULL, year INTEGER NOT NULL,
                             month INTEGER NOT NULL);
CREATE TABLE bench.fact_daily_price (
    variant_key INTEGER NOT NULL, security_key INTEGER NOT NULL, date_key INTEGER NOT NULL,
    source_ticker VARCHAR NOT NULL, open DOUBLE PRECISION, high DOUBLE PRECISION, low DOUBLE PRECISION,
    close DOUBLE PRECISION, adj_close DOUBLE PRECISION, volume BIGINT, split_factor DOUBLE PRECISION,
    ret_1d DOUBLE PRECISION, is_filled BOOLEAN NOT NULL, run_id VARCHAR NOT NULL);
"""
PK_PG = "ALTER TABLE bench.fact_daily_price ADD PRIMARY KEY (variant_key, security_key, date_key)"
FACT_COLS = ["variant_key", "security_key", "date_key", "source_ticker", "open", "high", "low", "close", "adj_close",
             "volume", "split_factor", "ret_1d", "is_filled", "run_id"]


# ------------------------------------------------------------------ queries (same SQL text on both engines)
def queries(last_year, sector, lookup_key):
    f, s, d = "bench.fact_daily_price", "bench.dim_security", "bench.dim_date"
    return [
        ("Q1", "Monthly avg close by sector", f"""
            SELECT s.sector, d.year, d.month, avg(f.adj_close) AS avg_close, count(*) AS n
            FROM {f} f JOIN {s} s ON s.security_key = f.security_key JOIN {d} d ON d.date_key = f.date_key
            WHERE f.variant_key = 1 GROUP BY s.sector, d.year, d.month"""),
        ("Q2", "Rolling 20-day average", f"""
            SELECT count(*) FILTER (WHERE adj_close > ma20) AS days_above, count(*) AS n FROM (
              SELECT adj_close, avg(adj_close) OVER (PARTITION BY security_key ORDER BY date_key
                                                     ROWS BETWEEN 19 PRECEDING AND CURRENT ROW) AS ma20
              FROM {f} WHERE variant_key = 1) w"""),
        ("Q3", "Top 20 daily movers in a year", f"""
            SELECT d.date, s.ticker, f.ret_1d
            FROM {f} f JOIN {s} s ON s.security_key = f.security_key JOIN {d} d ON d.date_key = f.date_key
            WHERE f.variant_key = 1 AND d.year = {last_year} AND f.ret_1d IS NOT NULL
            ORDER BY abs(f.ret_1d) DESC LIMIT 20"""),
        ("Q4", "Annualized volatility per stock-year", f"""
            SELECT f.security_key, d.year, stddev_samp(f.ret_1d) * sqrt(252) AS vol
            FROM {f} f JOIN {d} d ON d.date_key = f.date_key
            WHERE f.variant_key = 1 GROUP BY f.security_key, d.year"""),
        ("Q5", "Pair return correlation, one sector-year", f"""
            WITH r AS (SELECT f.security_key, f.date_key, f.ret_1d
                       FROM {f} f JOIN {s} s ON s.security_key = f.security_key JOIN {d} d ON d.date_key = f.date_key
                       WHERE f.variant_key = 1 AND s.sector = '{sector}' AND d.year = {last_year})
            SELECT count(*) FILTER (WHERE c >= 0.5) AS pass_gate, count(*) AS pairs FROM (
              SELECT a.security_key, b.security_key, corr(a.ret_1d, b.ret_1d) AS c
              FROM r a JOIN r b ON a.date_key = b.date_key AND a.security_key < b.security_key
              GROUP BY a.security_key, b.security_key) p"""),
        ("C1", "Control: one stock's full history (point lookup)", f"""
            SELECT date_key, adj_close FROM {f} WHERE variant_key = 1 AND security_key = {lookup_key}
            ORDER BY date_key"""),
    ]


# ------------------------------------------------------------------ data
def build_synthetic(con, securities, years, variants, seed):
    con.execute(f"SELECT setseed({seed})")
    con.execute(f"""CREATE TABLE bench.dim_security AS
        SELECT i::INTEGER AS security_key, 'S' || lpad(i::VARCHAR, 5, '0') AS ticker,
               list_extract({SECTORS}, (i % {len(SECTORS)}) + 1) AS sector
        FROM range(1, {securities + 1}) t(i)""")
    con.execute(f"""CREATE TABLE bench.dim_date AS
        SELECT (year(d) * 10000 + month(d) * 100 + day(d))::INTEGER AS date_key, d::DATE AS date,
               year(d)::INTEGER AS year, month(d)::INTEGER AS month
        FROM (SELECT unnest(range(DATE '{2025 - years}-01-01', DATE '2025-01-01', INTERVAL 1 DAY)) AS d)
        WHERE isodow(d) <= 5""")
    con.execute(f"""CREATE TABLE bench.fact_daily_price AS
        WITH base AS (
          SELECT v.v::INTEGER AS variant_key, s.security_key, s.ticker, d.date_key,
                 (random() - 0.5) * 0.04 AS r, random() AS u
          FROM range(1, {variants + 1}) v(v) CROSS JOIN bench.dim_security s CROSS JOIN bench.dim_date d),
        px AS (
          SELECT *, (20 + security_key % 180) * exp(sum(r) OVER (PARTITION BY variant_key, security_key
                                                                  ORDER BY date_key)) AS p
          FROM base)
        SELECT variant_key, security_key, date_key, ticker AS source_ticker,
               p * (1 - r / 2) AS open, p * (1 + abs(r)) AS high, p * (1 - abs(r)) AS low, p AS close, p AS adj_close,
               (100000 + u * 5000000)::BIGINT AS volume, 1.0 AS split_factor,
               CASE WHEN date_key = min(date_key) OVER (PARTITION BY variant_key, security_key) THEN NULL
                    ELSE exp(r) - 1 END AS ret_1d,
               u < 0.002 AS is_filled, 'bench' AS run_id
        FROM px ORDER BY variant_key, security_key, date_key""")


def build_from_warehouse(con):
    con.execute(f"ATTACH '{WAREHOUSE_DB}' AS wh (READ_ONLY)")
    con.execute("""CREATE TABLE bench.dim_security AS
        SELECT s.security_key, s.ticker, x.sector_name AS sector
        FROM wh.dim_security s LEFT JOIN wh.dim_sector x ON x.sector_key = s.sector_key""")
    con.execute("CREATE TABLE bench.dim_date AS SELECT date_key, date, year, month FROM wh.dim_date")
    con.execute(f"""CREATE TABLE bench.fact_daily_price AS SELECT {', '.join(FACT_COLS)} FROM wh.fact_daily_price
                    ORDER BY variant_key, security_key, date_key""")
    con.execute("DETACH wh")


def pg_connect():
    con = psycopg2.connect(host=os.getenv("META_DB_HOST", "postgres"), port=int(os.getenv("META_DB_PORT", "5432")),
                           dbname=os.environ["POSTGRES_DB"], user=os.environ["POSTGRES_USER"],
                           password=os.environ["POSTGRES_PASSWORD"])
    con.autocommit = True
    return con


def copy_to_pg(duck, pg, table, cols, chunk=500_000):
    """Stream a DuckDB table into PostgreSQL with COPY, in chunks (no temp files)."""
    cur = pg.cursor()
    reader = duck.execute(f"SELECT {', '.join(cols)} FROM bench.{table}")
    while True:
        rows = reader.fetchmany(chunk)
        if not rows:
            break
        buf = io.StringIO()
        w = csv.writer(buf)
        for r in rows:
            w.writerow(["" if v is None else v for v in r])
        buf.seek(0)
        cur.copy_expert(f"COPY bench.{table} ({', '.join(cols)}) FROM STDIN WITH (FORMAT csv, NULL '')", buf)


# ------------------------------------------------------------------ timing
def time_duck(con, sql, runs):
    con.execute(sql).fetchall()  # warm-up
    out = []
    for _ in range(runs):
        t = time.perf_counter()
        con.execute(sql).fetchall()
        out.append((time.perf_counter() - t) * 1000)
    return out


def time_pg(con, sql, runs):
    cur = con.cursor()
    cur.execute(sql); cur.fetchall()  # warm-up
    out = []
    for _ in range(runs):
        t = time.perf_counter()
        cur.execute(sql); cur.fetchall()
        out.append((time.perf_counter() - t) * 1000)
    return out


def mb(n):
    return n / 1024 / 1024


# ------------------------------------------------------------------ outputs
def chart_svg(rows):
    """Grouped horizontal bars of median ms per query, log scale. Self-contained SVG, no plotting library."""
    import math
    qs = [r for r in rows]
    w, left, right, top, bar, gap = 860, 300, 90, 56, 14, 22
    h = top + len(qs) * (2 * bar + gap) + 40
    vals = [v for r in qs for v in (r["pg_ms"], r["duck_ms"])]
    lo, hi = 10 ** math.floor(math.log10(max(min(vals), 0.01))), 10 ** math.ceil(math.log10(max(vals)))
    scale = lambda v: (math.log10(max(v, lo)) - math.log10(lo)) / (math.log10(hi) - math.log10(lo)) * (w - left - right)
    c_pg, c_dk, ink, mute, grid = "#1b365d", "#c98a00", "#121212", "#6f6e68", "#e3e2dc"
    s = [f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {w} {h}" font-family="IBM Plex Sans, Helvetica, Arial, sans-serif" font-size="12">',
         f'<rect width="{w}" height="{h}" fill="#fff"/>',
         f'<text x="0" y="18" font-size="15" font-weight="700" fill="{ink}">Median query time, PostgreSQL (row) vs. DuckDB (column)</text>',
         f'<rect x="0" y="30" width="12" height="10" fill="{c_pg}"/><text x="18" y="39" fill="{ink}">PostgreSQL 16</text>',
         f'<rect x="120" y="30" width="12" height="10" fill="{c_dk}"/><text x="138" y="39" fill="{ink}">DuckDB</text>',
         f'<text x="{w}" y="39" text-anchor="end" fill="{mute}">ms, log scale · speed-up = PostgreSQL / DuckDB</text>']
    e = lo
    while e <= hi:
        x = left + scale(e)
        s.append(f'<line x1="{x:.1f}" y1="{top - 6}" x2="{x:.1f}" y2="{h - 30}" stroke="{grid}"/>')
        s.append(f'<text x="{x:.1f}" y="{h - 14}" text-anchor="middle" fill="{mute}">{e:g}</text>')
        e *= 10
    y = top
    for r in qs:
        s.append(f'<text x="{left - 10}" y="{y + bar + 4}" text-anchor="end" fill="{ink}">{r["id"]} {r["name"]}</text>')
        for v, c in ((r["pg_ms"], c_pg), (r["duck_ms"], c_dk)):
            s.append(f'<rect x="{left}" y="{y}" width="{max(scale(v), 1):.1f}" height="{bar}" fill="{c}"/>')
            s.append(f'<text x="{left + scale(v) + 4:.1f}" y="{y + bar - 3}" fill="{mute}">{v:,.1f}</text>')
            y += bar
        s.append(f'<text x="{w}" y="{y - bar + 3}" text-anchor="end" font-weight="700" fill="{ink}">{r["speedup"]:.1f}×</text>')
        y += gap
    s.append("</svg>")
    return "\n".join(s)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--source", choices=["synthetic", "warehouse"], default="synthetic")
    ap.add_argument("--securities", type=int, default=2000)
    ap.add_argument("--years", type=int, default=10)
    ap.add_argument("--variants", type=int, default=2)
    ap.add_argument("--runs", type=int, default=5)
    ap.add_argument("--seed", type=float, default=0.42)
    ap.add_argument("--keep", action="store_true", help="keep the bench schema in PostgreSQL and the bench DuckDB file")
    args = ap.parse_args()
    OUT.mkdir(parents=True, exist_ok=True)

    # ---- DuckDB: build the bench file
    BENCH_DB.unlink(missing_ok=True)
    duck = duckdb.connect(str(BENCH_DB))
    duck.execute("CREATE SCHEMA bench")
    t0 = time.perf_counter()
    build_synthetic(duck, args.securities, args.years, args.variants, args.seed) if args.source == "synthetic" \
        else build_from_warehouse(duck)
    duck.execute("CHECKPOINT")
    duck_load_s = time.perf_counter() - t0
    n_rows, n_sec, n_var = duck.execute("SELECT count(*), count(DISTINCT security_key), count(DISTINCT variant_key) "
                                        "FROM bench.fact_daily_price").fetchone()
    last_year = duck.execute("SELECT max(d.year) FROM bench.dim_date d JOIN (SELECT DISTINCT date_key FROM "
                             "bench.fact_daily_price) f USING (date_key)").fetchone()[0]
    sector = duck.execute("SELECT s.sector FROM bench.dim_security s WHERE s.sector IS NOT NULL GROUP BY 1 "
                          "ORDER BY count(*) DESC, 1 LIMIT 1").fetchone()[0]
    lookup = duck.execute("SELECT min(security_key) FROM bench.fact_daily_price WHERE variant_key = 1").fetchone()[0]
    print(f"bench data: {n_rows:,} rows, {n_sec:,} securities, {n_var} variants (DuckDB build {duck_load_s:.1f}s)")

    # ---- PostgreSQL: same tables, COPY, primary key, VACUUM ANALYZE
    pg = pg_connect()
    cur = pg.cursor()
    cur.execute(TABLES_PG)
    t0 = time.perf_counter()
    copy_to_pg(duck, pg, "dim_security", ["security_key", "ticker", "sector"])
    copy_to_pg(duck, pg, "dim_date", ["date_key", "date", "year", "month"])
    copy_to_pg(duck, pg, "fact_daily_price", FACT_COLS)
    cur.execute(PK_PG)
    for t in ("fact_daily_price", "dim_security", "dim_date"):  # one statement each: VACUUM refuses a multi-statement block
        cur.execute(f"VACUUM ANALYZE bench.{t}")
    pg_load_s = time.perf_counter() - t0
    print(f"PostgreSQL load + PK + VACUUM ANALYZE {pg_load_s:.1f}s")

    # ---- sizes
    duck.close()
    duck_bytes = BENCH_DB.stat().st_size
    duck = duckdb.connect(str(BENCH_DB), read_only=True)
    cur.execute("""SELECT pg_relation_size('bench.fact_daily_price'),
                          pg_indexes_size('bench.fact_daily_price'),
                          pg_total_relation_size('bench.fact_daily_price'),
                          pg_total_relation_size('bench.dim_security') + pg_total_relation_size('bench.dim_date')""")
    pg_heap, pg_idx, pg_fact_total, pg_dims = cur.fetchone()

    # ---- queries
    results, raw = [], []
    for qid, name, sql in queries(last_year, sector, lookup):
        d_ms = time_duck(duck, sql, args.runs)
        p_ms = time_pg(pg, sql, args.runs)
        dm, pm = statistics.median(d_ms), statistics.median(p_ms)
        results.append({"id": qid, "name": name, "pg_ms": pm, "duck_ms": dm, "speedup": pm / dm})
        raw += [{"query": qid, "engine": e, "run": i + 1, "ms": round(v, 3)}
                for e, vs in (("postgresql", p_ms), ("duckdb", d_ms)) for i, v in enumerate(vs)]
        print(f"{qid} {name:<48} pg {pm:>10.1f} ms   duckdb {dm:>8.1f} ms   {pm / dm:>6.1f}x")

    # ---- environment
    cur.execute("SELECT version(), current_setting('shared_buffers'), current_setting('work_mem'), "
                "current_setting('max_parallel_workers_per_gather')")
    pg_ver, shared_buffers, work_mem, par = cur.fetchone()
    env = {"run_at": datetime.now(timezone.utc).isoformat(timespec="seconds"), "source": args.source,
           "rows": n_rows, "securities": n_sec, "variants": n_var, "runs": args.runs,
           "params": vars(args), "q3_q5_year": last_year, "q5_sector": sector, "c1_security_key": lookup,
           "duckdb": duckdb.__version__, "duckdb_threads": duck.execute("SELECT current_setting('threads')").fetchone()[0],
           "postgresql": pg_ver.split(" on ")[0], "pg_shared_buffers": shared_buffers, "pg_work_mem": work_mem,
           "pg_max_parallel_workers_per_gather": par, "cpu_count": os.cpu_count(),
           "load_seconds": {"duckdb_build": round(duck_load_s, 1), "postgresql_copy_pk_analyze": round(pg_load_s, 1)},
           "bytes": {"duckdb_file": duck_bytes, "pg_fact_heap": pg_heap, "pg_fact_indexes": pg_idx,
                     "pg_fact_total": pg_fact_total, "pg_dims_total": pg_dims}}

    # ---- write results
    with open(OUT / "results.csv", "w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=["query", "engine", "run", "ms"])
        w.writeheader(); w.writerows(raw)
    (OUT / "env.json").write_text(json.dumps(env, indent=2) + "\n")
    (OUT / "chart.svg").write_text(chart_svg(results) + "\n")
    pg_all = pg_fact_total + pg_dims
    md = [f"# Results: row store vs. column store (#49)", "",
          f"{n_rows:,} rows of `fact_daily_price` ({args.source}; {n_sec:,} securities × {n_var} variants), "
          f"median of {args.runs} warm runs. Run {env['run_at']}, {env['postgresql']} vs. DuckDB {env['duckdb']}, "
          f"{env['cpu_count']} CPUs.", "",
          "![Median query time](chart.svg)", "",
          "| Query | PostgreSQL (ms) | DuckDB (ms) | Speed-up |", "|---|---:|---:|---:|"]
    md += [f"| {r['id']} {r['name']} | {r['pg_ms']:,.1f} | {r['duck_ms']:,.1f} | {r['speedup']:.1f}× |" for r in results]
    md += ["", "| On disk | PostgreSQL | DuckDB |", "|---|---:|---:|",
           f"| fact_daily_price heap | {mb(pg_heap):,.0f} MB | |",
           f"| fact_daily_price primary-key index | {mb(pg_idx):,.0f} MB | |",
           f"| dimensions | {mb(pg_dims):,.1f} MB | |",
           f"| **total** | **{mb(pg_all):,.0f} MB** | **{mb(duck_bytes):,.0f} MB** (whole file) |",
           f"| ratio | {pg_all / duck_bytes:.1f}× | 1.0× |", "",
           f"Load: DuckDB build {duck_load_s:.1f} s; PostgreSQL COPY + primary key + VACUUM ANALYZE {pg_load_s:.1f} s.", ""]
    (OUT / "summary.md").write_text("\n".join(md))
    print(f"sizes: postgresql {mb(pg_all):,.0f} MB, duckdb {mb(duck_bytes):,.0f} MB -> {OUT}")

    # ---- clean up: the bench schema would otherwise sit in the metadata database
    duck.close()
    if not args.keep:
        cur.execute("DROP SCHEMA bench CASCADE")
        BENCH_DB.unlink(missing_ok=True)
        print("dropped PostgreSQL schema bench and the bench DuckDB file (pass --keep to inspect them)")


if __name__ == "__main__":
    main()
