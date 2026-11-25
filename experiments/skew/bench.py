"""#52 Benchmark: data skew in same-sector pair generation (size-aware partitions, salting).

    make bench-skew
    make bench-skew ARGS="--start 2021-01-01 --end 2021-12-31 --runs 1"

Workload: the correlation step of #39. Daily returns of one variant are self-joined inside a sector
(a.sector = b.sector, same day, a.ticker < b.ticker) and correlated per pair. The work of a sector grows with the square of
its size, so partitioning by sector is skewed. Strategies:
  project      spark_jobs/pair_candidates.py screen_pairs(), unchanged, Spark defaults (adaptive execution on)
  by_sector    both sides repartitioned by sector into --partitions partitions
  size_aware   partition key (sector, bucket of the day); a sector gets buckets in proportion to its number of pairs
  salted       partition key (sector, salt); only sectors above the median pair count are salted: the left side by
               hash(ticker) % salts, the right side copied to every salt
by_sector, size_aware and salted run with adaptive execution off, so Spark does not split skewed partitions itself;
project shows what the pipeline really does. Every strategy must return the same pairs and the same correlations.

Total runtime = wall time of writing all pairs to Spark's `noop` sink. Task times come from the Spark UI's REST API, for the
stage with the most executor run time (the join; in `project` the slowest stage of the job). One warm-up + N timed runs,
rotating order.
"""
import argparse
import csv
import json
import platform
import statistics
import sys
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import functions as F

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))  # noqa: E402 (no PYTHONPATH)
from spark_jobs.common.spark import get_spark
from spark_jobs.pair_candidates import screen_pairs

HERE = Path(__file__).resolve().parent
STRATEGIES = ("project", "by_sector", "size_aware", "salted")


def api(sc, path):
    with urllib.request.urlopen(f"{sc.uiWebUrl}/api/v1/applications/{sc.applicationId}/{path}", timeout=60) as r:
        return json.load(r)


def slowest_stage(sc, seen):
    """Task durations (s) of the new stage with the most executor run time."""
    for _ in range(100):
        stages = api(sc, "stages")
        if not any(s["status"] in ("ACTIVE", "PENDING") for s in stages):
            break
        time.sleep(0.1)
    new = [s for s in stages if s["stageId"] not in seen and s["status"] == "COMPLETE"]
    s = max(new, key=lambda x: x["executorRunTime"])
    tasks = api(sc, f"stages/{s['stageId']}/{s['attemptId']}/taskList?length=5000")
    return [t["duration"] / 1000 for t in tasks if t["status"] == "SUCCESS"], len(new), s


def corr_pairs(left, right, keys):
    a, b = left.alias("a"), right.alias("b")
    on = [F.col(f"a.{k}") == F.col(f"b.{k}") for k in (*keys, "trade_date")] + [F.col("a.ticker") < F.col("b.ticker")]
    return (a.join(b, on).groupBy(F.col("a.ticker").alias("ticker_a"), F.col("b.ticker").alias("ticker_b"))
            .agg(F.count(F.lit(1)).alias("n_obs"), F.corr("a.ret_1d", "b.ret_1d").alias("corr")))


def build(strategy, rets, sizes, n_part, spark):
    """rets: ticker, sector, trade_date, ret_1d. Returns the pairs DataFrame of a skew strategy."""
    if strategy == "by_sector":
        r = rets.repartition(n_part, "sector")
        return corr_pairs(r, r, ("sector",))
    pairs = {s: n * (n - 1) / 2 for s, n in sizes.items()}
    if strategy == "size_aware":
        per_part = sum(pairs.values()) / n_part
        buckets = spark.createDataFrame([(s, max(1, round(4 * p / per_part))) for s, p in pairs.items()],
                                        "sector string, _k int")
        r = (rets.join(F.broadcast(buckets), "sector")
             .withColumn("part", F.pmod(F.hash("trade_date"), F.col("_k"))).drop("_k")
             .repartition(n_part, "sector", "part"))
        return corr_pairs(r, r, ("sector", "part"))
    med = statistics.median(pairs.values())
    salts = spark.createDataFrame([(s, n_part if p > med else 1) for s, p in pairs.items()], "sector string, _k int")
    r = rets.join(F.broadcast(salts), "sector")
    left = (r.withColumn("salt", F.pmod(F.hash("ticker"), F.col("_k"))).drop("_k").repartition(n_part, "sector", "salt"))
    right = (r.withColumn("salt", F.explode(F.sequence(F.lit(0), F.col("_k") - 1))).drop("_k")
             .repartition(n_part, "sector", "salt"))
    return corr_pairs(left, right, ("sector", "salt"))


def run_once(spark, strategy, prices, sectors, rets, sizes, args):
    sc = spark.sparkContext
    project = strategy == "project"
    spark.conf.set("spark.sql.adaptive.enabled", "true" if project else "false")
    # lets a join on (key, trade_date) reuse a repartition by the key alone
    spark.conf.set("spark.sql.requireAllClusterKeysForCoPartition", "true" if project else "false")
    spark.conf.set("spark.sql.shuffle.partitions", "200" if project else str(args.partitions))
    seen = {s["stageId"] for s in api(sc, "stages")}
    t = time.perf_counter()
    if project:
        funnel, _ = screen_pairs(prices, sectors, variant_id=args.variant, run_id="bench", formation_start=args.start,
                                 formation_end=args.end)
        df = funnel.select("ticker_a", "ticker_b", "n_obs", "corr")
    else:
        df = build(strategy, rets, sizes, args.partitions, spark)
    df.write.format("noop").mode("overwrite").save()
    seconds = time.perf_counter() - t
    time.sleep(0.5)
    tasks, n_stages, stage = slowest_stage(sc, seen)
    med = statistics.median(tasks)
    return {"seconds": round(seconds, 3), "stages": n_stages, "join_tasks": len(tasks), "task_median_s": round(med, 3),
            "task_max_s": round(max(tasks), 3), "max_over_median": round(max(tasks) / max(med, 0.001), 2),
            "shuffle_read_mb": round(stage["shuffleReadBytes"] / 1e6, 1)}, tasks


def check_same(spark, prices, sectors, rets, sizes, args):
    """Same pairs, same correlations in every strategy; returns the pair count."""
    spark.conf.set("spark.sql.adaptive.enabled", "true")
    funnel, _ = screen_pairs(prices, sectors, variant_id=args.variant, run_id="bench", formation_start=args.start,
                             formation_end=args.end)
    agg = lambda df: df.agg(F.count(F.lit(1)), F.sum("n_obs"), F.round(F.sum("corr"), 3)).first()
    # the project keeps pairs without a common day (n_obs 0); the others never produce them
    got = {"project": agg(funnel.where("n_obs > 0"))}
    spark.conf.set("spark.sql.adaptive.enabled", "false")
    spark.conf.set("spark.sql.shuffle.partitions", str(args.partitions))
    spark.conf.set("spark.sql.requireAllClusterKeysForCoPartition", "false")
    for s in STRATEGIES[1:]:
        got[s] = agg(build(s, rets, sizes, args.partitions, spark))
    if len({tuple(v) for v in got.values()}) != 1:
        raise SystemExit(f"strategies disagree: {got}")
    return got["project"][0], got["project"][1]


def main():
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--variant", default="yf_clean_survivors")
    p.add_argument("--start", default="2020-01-01")
    p.add_argument("--end", default="2024-12-31")
    p.add_argument("--sector-csv", default=str(ROOT / "config" / "universe_milestone.csv"))
    p.add_argument("--partitions", type=int, default=16)
    p.add_argument("--runs", type=int, default=3)
    p.add_argument("--out", type=Path, default=HERE / "results")
    args = p.parse_args()

    spark = get_spark("bench_skew")
    spark.sparkContext.setLogLevel("ERROR")
    rows, all_tasks = [], []
    try:
        root = "s3a://lake/processed/prices/"
        prices = (spark.read.option("basePath", root).parquet(f"{root}variant_id={args.variant}/")
                  .where(F.col("dt").between(args.start, args.end))
                  .select("ticker", "trade_date", "ret_1d", "adj_close", F.lit(args.variant).alias("variant_id"))
                  .repartition(16).localCheckpoint())  # the same in-memory input for every strategy
        sectors = spark.read.option("header", True).csv(args.sector_csv).select("ticker", "sector").localCheckpoint()
        rets = (prices.join(F.broadcast(sectors), "ticker").select("ticker", "sector", "trade_date", "ret_1d")
                .localCheckpoint())
        sizes = {r["sector"]: r["n"] for r in
                 rets.groupBy("sector").agg(F.countDistinct("ticker").alias("n")).collect()}
        n_pairs, n_rows = check_same(spark, prices, sectors, rets, sizes, args)
        print(f"{rets.count():,} returns, {sum(sizes.values())} tickers, {n_pairs:,} pairs, {n_rows:,} joined rows; "
              f"strategies agree\nsectors: {dict(sorted(sizes.items(), key=lambda x: -x[1]))}", flush=True)
        for i in range(args.runs + 1):  # run 0 = warm-up
            for s in STRATEGIES[i % 4:] + STRATEGIES[:i % 4]:
                spark._jvm.System.gc()
                time.sleep(1)
                r, tasks = run_once(spark, s, prices, sectors, rets, sizes, args)
                rows.append({"strategy": s, "run": i, **r})
                all_tasks += [{"strategy": s, "run": i, "task_s": t} for t in tasks]
                print(f"  run {i} {s:<10} {r['seconds']:7.1f} s  tasks {r['join_tasks']:>4}  median {r['task_median_s']:6.2f}"
                      f"  max {r['task_max_s']:6.2f}  max/median {r['max_over_median']:5.1f}", flush=True)
        env = {"date": datetime.now(timezone.utc).isoformat(timespec="seconds"), "spark": spark.version,
               "cores": spark.sparkContext.defaultParallelism, "driver_memory": spark.conf.get("spark.driver.memory"),
               "arch": platform.machine(), "variant": args.variant, "window": [args.start, args.end],
               "tickers": sum(sizes.values()), "sector_sizes": sizes, "pairs": n_pairs, "joined_rows": n_rows,
               "partitions": args.partitions, "runs": args.runs}
    finally:
        spark.stop()
    args.out.mkdir(parents=True, exist_ok=True)
    for name, data in (("results.csv", rows), ("tasks.csv", all_tasks)):
        with open(args.out / name, "w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=list(data[0]), lineterminator="\n")
            w.writeheader()
            w.writerows(data)
    (args.out / "env.json").write_text(json.dumps(env, indent=2) + "\n")
    print("wrote", args.out)


if __name__ == "__main__":
    main()
