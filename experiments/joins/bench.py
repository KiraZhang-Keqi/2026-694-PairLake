"""#56 Benchmark: broadcast vs. shuffle join of processed/prices with dim_security.

    make bench-joins                        # real staging data + a scaled copy (~11M rows)
    make bench-joins ARGS="--scale 5 --runs 3"

Same join, three ways (inner join on ticker, current dim_security version + sector):
  shuffle    spark.sql.autoBroadcastJoinThreshold = -1, no hint    -> SortMergeJoin, both sides shuffled
  broadcast  same setting, broadcast() hint on dim_security        -> BroadcastHashJoin, no shuffle
  auto       Spark's default threshold (10 MB), no hint            -> what Spark picks by itself

Two datasets:
  staging    s3a://lake/processed/prices/ as it is (all variants, one small file per variant and day)
  scaled     the same rows copied --scale times with suffixed tickers, dim_security copied the same way, written to
             s3a://lake/tmp/bench_joins/ in 16 files and deleted afterwards

The result goes to Spark's `noop` sink: every joined row is produced, nothing is written, so the only shuffle is the
join's own. One warm-up + N timed runs per strategy; the order rotates. Shuffle bytes, records, spill and tasks come
from the Spark UI's REST API (the numbers the Stages page shows). The plan is checked: a run whose join operator is not
the expected one aborts the benchmark (`auto`: the operator planned before adaptive execution is reported). Row counts must be equal across strategies and equal to the fact rows.
"""
import argparse
import csv
import json
import os
import platform
import statistics
import sys
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

import duckdb
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))  # noqa: E402 (no PYTHONPATH)
from spark_jobs.common.spark import get_spark

HERE = Path(__file__).resolve().parent
PRICES = "s3a://lake/processed/prices/"
TMP = "s3a://lake/tmp/bench_joins/"
DEFAULT_THRESHOLD = "10485760b"
EXPECTED = {"shuffle": "SortMergeJoin", "broadcast": "BroadcastHashJoin"}
STRATEGIES = ("shuffle", "broadcast", "auto")
JOINS = ("SortMergeJoin", "BroadcastHashJoin", "ShuffledHashJoin", "BroadcastNestedLoopJoin")


def load_dim(spark):
    db = os.path.join(os.getenv("WAREHOUSE_DIR", "/opt/warehouse"), "pairlake.duckdb")
    con = duckdb.connect(db, read_only=True)
    rows = con.execute("""SELECT d.security_key, d.security_id, d.ticker, d.name, s.sector_name
                          FROM dim_security d LEFT JOIN dim_sector s USING (sector_key)
                          WHERE d.is_current""").fetchall()
    con.close()
    return spark.createDataFrame(rows, "security_key int, security_id string, ticker string, name string, "
                                       "sector string")


def suffixed(df, scale):
    copies = df.sparkSession.range(scale).withColumnRenamed("id", "_c")
    return (df.crossJoin(F.broadcast(copies)).withColumn("ticker", F.concat("ticker", F.lit("_"), F.col("_c")))
            .drop("_c"))


def stages(sc):
    url = f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}/stages"
    with urllib.request.urlopen(url, timeout=30) as r:
        return json.load(r)


def stage_metrics(sc, seen):
    """Totals of the stages finished since `seen`; waits until the UI store has no active stage."""
    for _ in range(50):
        now = stages(sc)
        if not any(s["status"] in ("ACTIVE", "PENDING") for s in now):
            break
        time.sleep(0.1)
    new = [s for s in now if s["stageId"] not in seen and s["status"] == "COMPLETE"]
    total = lambda k: sum(s[k] for s in new)
    return {"stages": len(new), "tasks": total("numCompleteTasks"), "shuffle_write_bytes": total("shuffleWriteBytes"),
            "shuffle_write_records": total("shuffleWriteRecords"), "shuffle_read_bytes": total("shuffleReadBytes"),
            "spill_disk_bytes": total("diskBytesSpilled")}


def joined(fact, dim, strategy):
    return fact.join(F.broadcast(dim) if strategy == "broadcast" else dim, "ticker")


def join_operator(df):
    plan = df._jdf.queryExecution().executedPlan().toString()
    return [j for j in JOINS if j in plan]


def run_once(spark, fact, dim, strategy):
    sc = spark.sparkContext
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", DEFAULT_THRESHOLD if strategy == "auto" else "-1")
    df = joined(fact, dim, strategy)
    ops = join_operator(df)
    if strategy in EXPECTED and ops != [EXPECTED[strategy]]:
        raise SystemExit(f"{strategy}: expected {EXPECTED[strategy]}, plan has {ops}")
    seen = {s["stageId"] for s in stages(sc)}
    t = time.perf_counter()
    df.write.format("noop").mode("overwrite").save()
    seconds = time.perf_counter() - t
    time.sleep(0.3)  # the UI store is filled by an asynchronous listener
    return {"seconds": seconds, "operator": "+".join(ops), **stage_metrics(sc, seen)}


def delete(spark, path):
    p = spark._jvm.org.apache.hadoop.fs.Path(path)
    p.getFileSystem(spark._jsc.hadoopConfiguration()).delete(p, True)


def bench(spark, name, fact, dim, runs, out):
    n_fact, n_dim = fact.count(), dim.count()
    counts = {}
    for s in STRATEGIES:
        spark.conf.set("spark.sql.autoBroadcastJoinThreshold", DEFAULT_THRESHOLD if s == "auto" else "-1")
        counts[s] = joined(fact, dim, s).agg(F.count(F.lit(1)), F.count("sector")).first()
    assert all(tuple(c) == (n_fact, n_fact) for c in counts.values()), (n_fact, counts)
    print(f"[{name}] {n_fact:,} fact rows x {n_dim:,} dim rows; join keeps every row in all strategies", flush=True)
    for i in range(runs + 1):  # run 0 = warm-up
        for s in STRATEGIES[i % 3:] + STRATEGIES[:i % 3]:  # rotate, so no strategy always runs after the shuffle
            spark._jvm.System.gc()  # lets Spark's cleaner delete the shuffle files of the previous run
            time.sleep(2)
            r = {"dataset": name, "fact_rows": n_fact, "dim_rows": n_dim, "strategy": s, "run": i,
                 **run_once(spark, fact, dim, s)}
            print(f"  run {i} {s:<9} {r['seconds']:7.2f} s  shuffle {r['shuffle_write_bytes'] / 1e6:9.2f} MB  "
                  f"{r['operator']}", flush=True)
            out.append(r)


def summarize(rows):
    lines = ["| Dataset | Strategy | Join operator | Median (s) | Min-max (s) | Shuffle write (MB) | Shuffle records | "
             "Stages | Tasks | Disk spill (MB) |", "|---|---|---|---:|---|---:|---:|---:|---:|---:|"]
    for ds in dict.fromkeys(r["dataset"] for r in rows):
        for s in STRATEGIES:
            rs = [r for r in rows if r["dataset"] == ds and r["strategy"] == s and r["run"] > 0]
            med = lambda k: statistics.median(r[k] for r in rs)
            lines.append(
                f"| {ds} ({rs[0]['fact_rows']:,} x {rs[0]['dim_rows']:,}) | {s} | {rs[0]['operator']} | "
                f"{med('seconds'):.2f} | {min(r['seconds'] for r in rs):.2f}-{max(r['seconds'] for r in rs):.2f} | "
                f"{med('shuffle_write_bytes') / 1e6:.2f} | {med('shuffle_write_records'):,.0f} | {med('stages'):.0f} | "
                f"{med('tasks'):.0f} | {med('spill_disk_bytes') / 1e6:.1f} |")
    return "\n".join(lines) + "\n"


def main():
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--scale", type=int, default=20, help="copies in the scaled dataset (0 = skip it)")
    p.add_argument("--runs", type=int, default=5, help="timed runs per strategy (after one warm-up)")
    p.add_argument("--out", type=Path, default=HERE / "results")
    args = p.parse_args()

    spark = get_spark("bench_joins")
    spark.sparkContext.setLogLevel("ERROR")
    rows = []
    try:
        # as Parquet: rows sent from the driver carry no size statistics, `auto` would not know the table is small
        load_dim(spark).coalesce(1).write.mode("overwrite").parquet(TMP + "dim_staging/")
        dim = spark.read.parquet(TMP + "dim_staging/")
        fact = spark.read.option("basePath", PRICES).parquet(PRICES + "variant_id=*/")
        bench(spark, "staging", fact, dim, args.runs, rows)
        if args.scale:
            spark.conf.set("spark.sql.autoBroadcastJoinThreshold", DEFAULT_THRESHOLD)
            suffixed(fact, args.scale).repartition(16).write.mode("overwrite").parquet(TMP + "prices/")
            suffixed(dim, args.scale).coalesce(1).write.mode("overwrite").parquet(TMP + "dim_scaled/")
            bench(spark, f"scaled x{args.scale}", spark.read.parquet(TMP + "prices/"),
                  spark.read.parquet(TMP + "dim_scaled/"), args.runs, rows)
        env = {"date": datetime.now(timezone.utc).isoformat(timespec="seconds"), "spark": spark.version,
               "master": spark.sparkContext.master, "cores": spark.sparkContext.defaultParallelism,
               "driver_memory": spark.conf.get("spark.driver.memory"),
               "shuffle_partitions": spark.conf.get("spark.sql.shuffle.partitions"),
               "adaptive": spark.conf.get("spark.sql.adaptive.enabled"), "python": platform.python_version(),
               "arch": platform.machine(), "scale": args.scale, "runs": args.runs}
    finally:
        delete(spark, TMP)
        spark.stop()
    args.out.mkdir(parents=True, exist_ok=True)
    with open(args.out / "results.csv", "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows({**r, "seconds": round(r["seconds"], 4)} for r in rows)
    (args.out / "env.json").write_text(json.dumps(env, indent=2) + "\n")
    (args.out / "summary.md").write_text("# Broadcast vs. shuffle join (#56)\n\n" + summarize(rows))
    print(summarize(rows))


if __name__ == "__main__":
    main()
