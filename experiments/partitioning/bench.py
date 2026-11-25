"""#50 Benchmark: partition pruning and sort-based row-group skipping (DuckDB on Parquet in MinIO).

    make bench-partitioning
    make bench-partitioning ARGS="--copies 10 --runs 3"

A. Pruning, on the real processed/prices/variant_id=<variant>/dt=<day>/ files:
     one month with the partition filter (dt BETWEEN ...)   vs. without it (trade_date BETWEEN ...), same rows
     one ticker on the same layout (no partition filter can help)
B. Sorting, on three single-file copies of the same rows (the variant copied --copies times with suffixed tickers;
   every copy has its own factor on prices, returns and volume, because identical copies would compress unrealistically):
     sorted by (ticker, trade_date)  |  by date (trade_date, ticker)  |  unsorted (random order)
     query: one ticker's full history

Files read and HTTP GETs / bytes come from EXPLAIN ANALYZE. Row groups read = row groups whose ticker min/max statistics
contain the ticker (parquet_metadata): those the reader cannot skip. Times are client-side wall time on a fresh
connection per run (file listing and footers included, nothing cached by DuckDB); one warm-up + N timed runs, the order
of the variants rotates. Every variant of a query must return the same result. The copies in s3://lake/tmp/ are deleted.
"""
import argparse
import csv
import json
import os
import platform
import re
import statistics
import time
from datetime import datetime, timezone
from pathlib import Path

import duckdb
import s3fs

HERE = Path(__file__).resolve().parent
LAKE = "s3://lake"
TMP = "lake/tmp/bench_partitioning"
ROW_GROUP = 122_880  # DuckDB's default
MONTH = ("2024-06-01", "2024-06-30")
UNIT = {"bytes": 1, "KiB": 2 ** 10, "MiB": 2 ** 20, "GiB": 2 ** 30}


def connect():
    con = duckdb.connect()
    host = os.getenv("MINIO_ENDPOINT", "http://minio:9000").split("://")[-1]
    con.execute("LOAD httpfs")
    con.execute(f"""CREATE SECRET (TYPE S3, KEY_ID '{os.environ["MINIO_ROOT_USER"]}',
                    SECRET '{os.environ["MINIO_ROOT_PASSWORD"]}', ENDPOINT '{host}', URL_STYLE 'path', USE_SSL false,
                    REGION 'us-east-1')""")
    return con


def explain(sql):
    """Files read, GET requests and bytes received, from EXPLAIN ANALYZE on a fresh connection."""
    con = connect()
    text = con.execute("EXPLAIN ANALYZE " + sql).fetchall()[0][1]
    con.close()
    flat = re.sub(r"[│\s]+", " ", text)
    size = re.search(r"in: ([\d.]+) (bytes|KiB|MiB|GiB)", flat)
    return {"files_read": int(re.search(r"Total Files Read: (\d+)", flat)[1]),
            "http_get": int(re.search(r"#GET: (\d+)", flat)[1]),
            "mib_received": round(float(size[1]) * UNIT[size[2]] / 2 ** 20, 3)}


def timed(sql):
    con = connect()
    t = time.perf_counter()
    result = con.execute(sql).fetchall()
    seconds = time.perf_counter() - t
    con.close()
    return seconds, [tuple(round(v, 6) if isinstance(v, float) else v for v in r) for r in result]


def run_group(part, queries, runs, rows, pause=0.0):
    """queries: {label: (sql, extra columns)}; all must return the same result."""
    labels, stats = list(queries), {k: explain(sql) for k, (sql, _) in queries.items()}
    results = {}
    for i in range(runs + 1):  # run 0 = warm-up
        for k in labels[i % len(labels):] + labels[:i % len(labels)]:
            seconds, result = timed(queries[k][0])
            time.sleep(pause)  # not timed: lets the network ports of ~1,000 connections free up
            assert results.setdefault("result", result) == result, (part, k, results["result"], result)
            rows.append({"part": part, "layout_or_filter": k, "run": i, "seconds": round(seconds, 4), **stats[k],
                         "row_groups_read": None, "row_groups_total": None, **queries[k][1]})
    print(f"[{part}] result {results['result']}", flush=True)


def row_groups(con, path, ticker):
    """(row groups whose ticker min/max contains `ticker`, all row groups) of one file."""
    return con.execute("""SELECT count(*) FILTER (WHERE ? BETWEEN stats_min_value AND stats_max_value), count(*)
                          FROM parquet_metadata(?) WHERE path_in_schema = 'ticker'""", [ticker, path]).fetchone()


def summarize(rows):
    out = ["| Part | Layout / filter | Files read | GET requests | Data received (MiB) | Row groups read | "
           "Median (ms) | Min-max (ms) |", "|---|---|---:|---:|---:|---:|---:|---|"]
    for part, k in dict.fromkeys((r["part"], r["layout_or_filter"]) for r in rows):
        rs = [r for r in rows if (r["part"], r["layout_or_filter"]) == (part, k) and r["run"] > 0]
        ms, r = [x["seconds"] * 1000 for x in rs], rs[0]
        rg = "" if r["row_groups_total"] is None else f"{r['row_groups_read']} of {r['row_groups_total']}"
        out.append(f"| {part} | {k} | {r['files_read']} | {r['http_get']} | {r['mib_received']:.2f} | {rg} | "
                   f"{statistics.median(ms):.0f} | {min(ms):.0f}-{max(ms):.0f} |")
    return "\n".join(out) + "\n"


def main():
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--variant", default="yf_clean_survivors")
    p.add_argument("--ticker", default="NVDA")
    p.add_argument("--copies", type=int, default=30, help="copies of the variant in part B")
    p.add_argument("--runs", type=int, default=7)
    p.add_argument("--pause", type=float, default=5, help="seconds after each timed part-A query (network ports)")
    p.add_argument("--out", type=Path, default=HERE / "results")
    args = p.parse_args()

    rows, con = [], connect()
    src = f"read_parquet('{LAKE}/processed/prices/variant_id={args.variant}/*/*.parquet', hive_partitioning = true)"
    n_files, n_rows = con.execute(f"SELECT count(DISTINCT filename), count(*) FROM {src.replace(')', ', filename = true)')}"
                                  ).fetchone()
    agg = "SELECT count(*), avg(adj_close), sum(volume)"
    between = f"BETWEEN DATE '{MONTH[0]}' AND DATE '{MONTH[1]}'"
    run_group("A month", {"with dt filter": (f"{agg} FROM {src} WHERE dt {between}", {}),
                          "without dt filter": (f"{agg} FROM {src} WHERE trade_date {between}", {})}, args.runs, rows, args.pause)
    run_group("A one ticker", {"dt-partitioned files": (f"{agg} FROM {src} WHERE ticker = '{args.ticker}'", {})},
              args.runs, rows, args.pause)

    fs = s3fs.S3FileSystem(key=os.environ["MINIO_ROOT_USER"], secret=os.environ["MINIO_ROOT_PASSWORD"],
                           client_kwargs={"endpoint_url": os.getenv("MINIO_ENDPOINT", "http://minio:9000")})
    try:
        con.execute("SELECT setseed(0.42)")
        con.execute(f"""CREATE TABLE px AS
            SELECT s.* EXCLUDE (dt, ticker)
                       REPLACE (s.open * c.f AS open, s.high * c.f AS high, s.low * c.f AS low, s.close * c.f AS close,
                                s.adj_close * c.f AS adj_close, s.ret_1d * c.f AS ret_1d,
                                (s.volume * c.f)::BIGINT AS volume),
                   s.ticker || '_' || lpad(c.i::VARCHAR, 2, '0') AS ticker
            FROM {src} s CROSS JOIN (SELECT i, 1 + random() AS f FROM range({args.copies}) r(i)) c""")
        n_b, n_t = con.execute("SELECT count(*), count(DISTINCT ticker) FROM px").fetchone()
        ticker, queries, size = f"{args.ticker}_07" if args.copies > 7 else f"{args.ticker}_00", {}, {}
        for name, order in (("sorted (ticker, trade_date)", "ticker, trade_date"),
                            ("by date (trade_date, ticker)", "trade_date, ticker"), ("unsorted (random)", "random()")):
            path = f"s3://{TMP}/{name.split(' ')[0]}.parquet"
            con.execute(f"COPY (SELECT * FROM px ORDER BY {order}) TO '{path}' (FORMAT parquet, ROW_GROUP_SIZE {ROW_GROUP})")
            read, total = row_groups(con, path, ticker)
            size[name] = round(fs.info(path.removeprefix("s3://"))["size"] / 2 ** 20, 1)
            queries[name] = (f"{agg} FROM read_parquet('{path}') WHERE ticker = '{ticker}'",
                             {"row_groups_read": read, "row_groups_total": total})
        con.execute("DROP TABLE px")
        run_group("B one ticker", queries, args.runs, rows)
    finally:
        if fs.exists(TMP):
            fs.rm(TMP, recursive=True)

    env = {"date": datetime.now(timezone.utc).isoformat(timespec="seconds"), "duckdb": duckdb.__version__,
           "threads": con.execute("SELECT current_setting('threads')").fetchone()[0], "arch": platform.machine(),
           "variant": args.variant, "part_a_files": n_files, "part_a_rows": n_rows, "part_b_rows": n_b,
           "part_b_tickers": n_t, "part_b_ticker": ticker, "part_b_file_mib": size, "row_group_rows": ROW_GROUP,
           "runs": args.runs}
    args.out.mkdir(parents=True, exist_ok=True)
    with open(args.out / "results.csv", "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]), lineterminator="\n")
        w.writeheader()
        w.writerows(rows)
    (args.out / "env.json").write_text(json.dumps(env, indent=2) + "\n")
    (args.out / "summary.md").write_text("# Partition pruning and sorting (#50)\n\n" + summarize(rows))
    print(summarize(rows))
    print(json.dumps(env))


if __name__ == "__main__":
    main()
