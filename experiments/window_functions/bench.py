"""#57: rolling spread z-score — DuckDB SQL window functions vs. Spark, same data, same definition.

    make bench-window            # = python experiments/window_functions/bench.py in the airflow-scheduler container
    python experiments/window_functions/bench.py [--runs 5] [--db /opt/warehouse/pairlake.duckdb]

Definition (spark_jobs/pair_signals.py): spread = log(price_a) - hedge_ratio * log(price_b) on the days both legs
have a price; over the last `lookback` rows of each (variant, pair) series, mean and sample standard deviation,
null until the window is full; z = (spread - mean) / std, null when std = 0. Lookbacks 30, 60, 90 (the grid).

1. Validation: the DuckDB SQL z-score of every (variant, pair, lookback, day) in fact_signal is compared with the
   z-score the Spark job wrote there (the production run, window on test-window prices) -> max |difference| and
   rows where only one side is null.
2. Timing, both engines in the same container on the same Parquet file, DuckDB limited to Spark's core count:
     traded    the cointegrated pairs of all variants (fact_pair_stats), 2022-2024  (the production workload)
     screened  every same-sector pair of yf_clean_pit, hedge ratio 1, 2022-2024     (~50x larger)
   Each run computes z for the three lookbacks and aggregates (count, sum) so the whole window is evaluated;
   one warm-up, then --runs timed runs; the median is reported. On `screened` the two engines' z-scores are also
   compared row by row.
Writes results/results.csv, results/validation.csv, summary.md, chart.svg, env.json.
"""
import argparse
import csv
import json
import os
import platform
import shutil
import statistics
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import duckdb

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
sys.path.insert(0, str(ROOT))  # noqa: E402
LOOKBACKS = (30, 60, 90)
TMP = Path(os.getenv("BENCH_TMP", "/tmp/pairlake_bench_window"))
INK, MUTED, DUCK, SPARK = "#121212", "#6f6e68", "#b5452a", "#1b365d"

SPREADS = {
    "traded": """
        WITH px AS (SELECT p.variant_key, p.source_ticker AS ticker, p.date_key, p.adj_close
                    FROM fact_daily_price p WHERE p.adj_close > 0)
        SELECT v.variant_id, s.pair_id, d.date AS trade_date,
               ln(a.adj_close) - s.hedge_ratio * ln(b.adj_close) AS spread
        FROM fact_pair_stats s JOIN dim_variant v USING (variant_key)
        JOIN px a ON a.variant_key = s.variant_key AND a.ticker = split_part(s.pair_id, ':', 1)
        JOIN px b ON b.variant_key = s.variant_key AND b.ticker = split_part(s.pair_id, ':', 2)
                 AND b.date_key = a.date_key
        JOIN dim_date d ON d.date_key = a.date_key""",
    "screened": """
        WITH px AS (SELECT p.source_ticker AS ticker, p.date_key, p.adj_close
                    FROM fact_daily_price p JOIN dim_variant v USING (variant_key)
                    WHERE v.variant_id = 'yf_clean_pit' AND p.adj_close > 0),
             pairs AS (SELECT DISTINCT f.pair_id FROM fact_pair_funnel f JOIN dim_variant v USING (variant_key)
                       WHERE v.variant_id = 'yf_clean_pit')
        SELECT 'yf_clean_pit' AS variant_id, pairs.pair_id, d.date AS trade_date,
               ln(a.adj_close) - ln(b.adj_close) AS spread
        FROM pairs
        JOIN px a ON a.ticker = split_part(pairs.pair_id, ':', 1)
        JOIN px b ON b.ticker = split_part(pairs.pair_id, ':', 2) AND b.date_key = a.date_key
        JOIN dim_date d ON d.date_key = a.date_key""",
}


def duck_z_sql(source, lookback):
    w = f"(PARTITION BY variant_id, pair_id ORDER BY trade_date ROWS BETWEEN {lookback - 1} PRECEDING AND CURRENT ROW)"
    return f"""
        SELECT variant_id, pair_id, trade_date, {lookback} AS lookback,
               CASE WHEN n = {lookback} AND sd > 0 THEN (spread - mu) / sd END AS zscore
        FROM (SELECT *, count(spread) OVER {w} AS n, avg(spread) OVER {w} AS mu, stddev_samp(spread) OVER {w} AS sd
              FROM {source})"""


def duck_all(source):
    return " UNION ALL ".join(duck_z_sql(source, lb) for lb in LOOKBACKS)


def spark_z(spark, path):
    from pyspark.sql import Window, functions as F
    df = spark.read.parquet(str(path))
    w = Window.partitionBy("variant_id", "pair_id").orderBy("trade_date")
    parts = []
    for lb in LOOKBACKS:
        r = w.rowsBetween(1 - lb, 0)
        p = (df.withColumn("n", F.count("spread").over(r)).withColumn("mu", F.avg("spread").over(r))
             .withColumn("sd", F.stddev_samp("spread").over(r))
             .select("variant_id", "pair_id", "trade_date", F.lit(lb).alias("lookback"),
                     F.when((F.col("n") == lb) & (F.col("sd") > 0), (F.col("spread") - F.col("mu")) / F.col("sd"))
                     .alias("zscore")))
        parts.append(p)
    out = parts[0]
    for p in parts[1:]:
        out = out.unionByName(p)
    return out


def timed(fn, runs):
    fn()  # warm-up
    times = []
    for _ in range(runs):
        t = time.perf_counter()
        fn()
        times.append(time.perf_counter() - t)
    return times


def validate(con):
    """DuckDB z vs. the Spark job's fact_signal.zscore (production run)."""
    # the production run computed the window on test-window prices only (pair_variants.py without
    # --warmup-from-formation): same input here, so the first lookback-1 test days are null on both sides
    con.execute("""CREATE TEMP TABLE spreads_test AS
                   SELECT * FROM spreads_traded WHERE trade_date >= (SELECT min(d.date) FROM fact_signal s
                                                                     JOIN dim_date d USING (date_key))""")
    con.execute(f"CREATE TEMP TABLE z_duck AS {duck_all('spreads_test')}")
    return con.execute("""
        WITH spark AS (
            SELECT v.variant_id, s.pair_id, d.date AS trade_date,
                   CAST(regexp_extract(s.param_set_id, 'lb(\\d+)_', 1) AS INT) AS lookback, s.zscore
            FROM fact_signal s JOIN dim_variant v USING (variant_key) JOIN dim_date d USING (date_key))
        SELECT s.lookback, count(*) AS spark_rows, count(z.pair_id) AS matched,
               count(*) FILTER (WHERE (s.zscore IS NULL) <> (z.zscore IS NULL)) AS null_mismatch,
               max(abs(s.zscore - z.zscore)) AS max_abs_diff
        FROM spark s LEFT JOIN z_duck z USING (variant_id, pair_id, trade_date, lookback)
        GROUP BY s.lookback ORDER BY s.lookback""").fetchall()


def chart(rows, path):
    scales = list(dict.fromkeys(r["scale"] for r in rows))
    W, LEFT, RIGHT, TOP, ROW, GAP = 760, 170, 90, 70, 24, 18
    H = TOP + len(scales) * (2 * ROW + GAP) + 20
    med = {(r["scale"], r["engine"]): r["median_s"] for r in rows}
    s = [f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" font-family="IBM Plex Sans, Helvetica, '
         'Arial, sans-serif" font-size="12" role="img" aria-label="Rolling z-score runtime, DuckDB vs Spark">',
         f'<rect width="{W}" height="{H}" fill="#fff"/>',
         f'<text x="0" y="18" font-size="15" font-weight="700" fill="{INK}">Rolling z-score (3 lookbacks): '
         'DuckDB SQL vs. Spark</text>',
         f'<text x="0" y="38" fill="{MUTED}">Median seconds per run, same container, same Parquet input, same '
         'core count; bars scaled per workload</text>']
    for i, sc in enumerate(scales):
        y0 = TOP + i * (2 * ROW + GAP)
        mx = max(med[(sc, e)] for e in ("duckdb", "spark"))
        n = next(r["rows"] for r in rows if r["scale"] == sc)
        s.append(f'<text x="{LEFT - 10}" y="{y0 + ROW + 4}" text-anchor="end" fill="{INK}">{sc} '
                 f'({n:,} rows)</text>')
        for j, (e, col) in enumerate((("duckdb", DUCK), ("spark", SPARK))):
            w = (W - LEFT - RIGHT) * med[(sc, e)] / mx
            y = y0 + j * ROW
            s.append(f'<rect x="{LEFT}" y="{y + 2}" width="{w:.1f}" height="{ROW - 4}" fill="{col}"/>')
            s.append(f'<text x="{LEFT + w + 6:.1f}" y="{y + ROW - 8}" fill="{INK}">{e} {med[(sc, e)]:.2f} s</text>')
    s.append("</svg>")
    path.write_text("\n".join(s) + "\n")


def main():
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--db", default=os.getenv("WAREHOUSE_DB", "/opt/warehouse/pairlake.duckdb"))
    p.add_argument("--runs", type=int, default=5)
    p.add_argument("--out", type=Path, default=HERE / "results")
    args = p.parse_args()

    from spark_jobs.common.spark import get_spark
    shutil.rmtree(TMP, ignore_errors=True)
    TMP.mkdir(parents=True)
    spark = get_spark("bench_window")
    spark.sparkContext.setLogLevel("ERROR")
    cores = spark.sparkContext.defaultParallelism
    con = duckdb.connect(args.db, read_only=True)
    con.execute(f"SET threads = {cores}")
    rows, sizes = [], {}
    try:
        for scale, sql in SPREADS.items():
            path = TMP / f"{scale}.parquet"
            con.execute(f"CREATE TEMP TABLE spreads_{scale} AS {sql}")
            con.execute(f"COPY spreads_{scale} TO '{path}' (FORMAT PARQUET)")
            sizes[scale] = con.execute(f"SELECT count(*), count(DISTINCT variant_id || pair_id) FROM spreads_{scale}").fetchone()
        val = validate(con)

        for scale in SPREADS:
            path = TMP / f"{scale}.parquet"
            q = f"SELECT count(zscore), sum(zscore) FROM ({duck_all(f'read_parquet({chr(39)}{path}{chr(39)})')})"
            duck_t = timed(lambda: con.execute(q).fetchall(), args.runs)
            from pyspark.sql import functions as F
            spark_t = timed(lambda: spark_z(spark, path).agg(F.count("zscore"), F.sum("zscore")).collect(), args.runs)
            for e, t in (("duckdb", duck_t), ("spark", spark_t)):
                rows.append({"scale": scale, "engine": e, "rows": sizes[scale][0], "series": sizes[scale][1],
                             "lookbacks": len(LOOKBACKS), "runs": args.runs, "median_s": statistics.median(t),
                             "min_s": min(t), "max_s": max(t)})
        # row-by-row agreement of the two engines on the large workload
        spark_z(spark, TMP / "screened.parquet").write.parquet(str(TMP / "z_spark"))
        diff = con.execute(f"""
            SELECT count(*), max(abs(d.zscore - s.zscore)),
                   count(*) FILTER (WHERE (d.zscore IS NULL) <> (s.zscore IS NULL))
            FROM ({duck_all("spreads_screened")}) d
            JOIN read_parquet('{TMP}/z_spark/*.parquet') s USING (variant_id, pair_id, trade_date, lookback)""").fetchone()
        env = {"date": datetime.now(timezone.utc).isoformat(timespec="seconds"), "spark": spark.version,
               "master": spark.sparkContext.master, "cores": cores,
               "driver_memory": spark.conf.get("spark.driver.memory"),
               "shuffle_partitions": spark.conf.get("spark.sql.shuffle.partitions"),
               "adaptive": spark.conf.get("spark.sql.adaptive.enabled"), "duckdb": duckdb.__version__,
               "duckdb_threads": cores, "python": platform.python_version(), "arch": platform.machine(),
               "cpus_visible": os.cpu_count(), "runs": args.runs, "warehouse": args.db}
    finally:
        spark.stop()
        shutil.rmtree(TMP, ignore_errors=True)

    args.out.mkdir(parents=True, exist_ok=True)
    with open(args.out / "results.csv", "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]), lineterminator="\n")
        w.writeheader()
        w.writerows({k: round(v, 4) if isinstance(v, float) else v for k, v in r.items()} for r in rows)
    with open(args.out / "validation.csv", "w", newline="") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(["comparison", "lookback", "rows", "matched", "null_mismatch", "max_abs_diff"])
        for lb, n, m, nm, d in val:
            w.writerow(["duckdb_vs_fact_signal", lb, n, m, nm, d])
        w.writerow(["duckdb_vs_spark_screened", "30,60,90", diff[0], diff[0], diff[2], diff[1]])
    (args.out / "env.json").write_text(json.dumps(env, indent=2) + "\n")
    chart(rows, args.out / "chart.svg")
    lines = ["# Rolling z-score: DuckDB SQL vs. Spark (#57)\n",
             "| Workload | Rows | Series | Engine | Median s | Min s | Max s |", "|---|---:|---:|---|---:|---:|---:|"]
    lines += [f"| {r['scale']} | {r['rows']:,} | {r['series']:,} | {r['engine']} | {r['median_s']:.3f} | "
              f"{r['min_s']:.3f} | {r['max_s']:.3f} |" for r in rows]
    lines += ["", "| Comparison | Lookback | Rows | Matched | Null mismatch | Max \\|diff\\| |", "|---|---|---:|---:|---:|---:|"]
    lines += [f"| DuckDB vs. fact_signal (Spark job) | {lb} | {n:,} | {m:,} | {nm} | {d:.3e} |" for lb, n, m, nm, d in val]
    lines += [f"| DuckDB vs. Spark, screened | all | {diff[0]:,} | {diff[0]:,} | {diff[2]} | {diff[1]:.3e} |"]
    (args.out / "summary.md").write_text("\n".join(lines) + "\n")
    print("\n".join(lines))


if __name__ == "__main__":
    main()
