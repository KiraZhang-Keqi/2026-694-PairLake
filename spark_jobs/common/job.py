"""Shared CLI + run bookkeeping for the staging Spark jobs (#29, #30, #31).

Every job:
    spark-submit spark_jobs/<job>.py --variant <variant_id> (--date YYYY-MM-DD | --start ... --end ...) [--run-id ...]
  * resolves the variant from config/variants.yml (dq/variants.py),
  * logs one meta.pipeline_runs row (run_id from Airflow, or manual.<task>__<variant>.<date>.<n>),
  * writes `variant_id` + `run_id` on every row and overwrites only the (variant_id, dt) partitions it produced,
  * exits 0 ok, 1 error (run `failed`), 2 a DQ check blocked (run `blocked`).
"""
import argparse
import datetime as dt
import os
import traceback

from dq import meta_log
from dq.runner import DQBlocked
from dq.variants import get_variant
from spark_jobs.common.partitions import clear_stale_partitions, days_in

LAKE = os.getenv("PAIRLAKE_LAKE_ROOT", "s3a://lake").rstrip("/")


def is_isolated_lake(path):
    prefix = "s3a://lake/tmp/"
    return (path.startswith(prefix) and bool(path[len(prefix):])
            and all(part not in ("", ".", "..") for part in path[len(prefix):].split("/")))


def parser(description, variant=True):
    p = argparse.ArgumentParser(description=description)
    if variant:
        p.add_argument("--variant", required=True, help="variant_id from config/variants.yml")
    p.add_argument("--date", type=dt.date.fromisoformat, help="one trade date (daily DAG: {{ ds }})")
    p.add_argument("--start", type=dt.date.fromisoformat)
    p.add_argument("--end", type=dt.date.fromisoformat, help="inclusive")
    p.add_argument("--run-id", help="Airflow run id <dag_id>.<task_id>.<ds>.<try>")
    return p


def window(args):
    if args.date:
        return args.date, args.date
    if not (args.start and args.end):
        raise SystemExit("give --date or both --start and --end")
    return args.start, args.end


def run(task, args, body, spark_app=None):
    """Execute body(spark, variant, run_id, start, end) -> (rows_in, rows_out, rows_quarantined) with logging."""
    from spark_jobs.common.spark import get_spark

    start, end = window(args)
    variant = get_variant(args.variant) if getattr(args, "variant", None) else None
    vid = variant["variant_id"] if variant else None
    run_id = meta_log.log_run_start(f"{task}__{vid}" if vid and not args.run_id else task, variant_id=vid,
                                    logical_date=end, run_id=args.run_id)
    print(f"[{task}] run_id={run_id} variant={vid} window={start}..{end}", flush=True)
    spark = get_spark(spark_app or task)
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    spark.sparkContext.setLogLevel("ERROR")
    try:
        rows_in, rows_out, rows_q = body(spark, variant, run_id, start, end)
        meta_log.log_run_end(run_id, rows_in, rows_out, rows_q, status="success")
        print(f"[{task}] done rows_in={rows_in} rows_out={rows_out} rows_quarantined={rows_q}", flush=True)
        return 0
    except DQBlocked as e:
        meta_log.log_run_end(run_id, status="blocked", error=str(e))
        print(f"[{task}] BLOCKED: {e}", flush=True)
        return 2
    except Exception as e:
        meta_log.log_run_end(run_id, status="failed", error=f"{type(e).__name__}: {e}")
        traceback.print_exc()
        return 1
    finally:
        spark.stop()


def write_partitions(df, path, sort_cols=("ticker", "trade_date"), partition_col="dt", window=None):
    """One file per dt partition, rows sorted; only the partitions present in df are replaced. With window=(start, end)
    the partitions of that window that df does not contain are removed too (stale rows of an earlier run).
    Pass a cached / checkpointed df."""
    (df.repartition(partition_col).sortWithinPartitions(*sort_cols)
     .write.mode("overwrite").partitionBy(partition_col).parquet(path))
    if window:
        removed = clear_stale_partitions(df.sparkSession, path, *window, keep=days_in(df, partition_col))
        if removed:
            print(f"  removed {len(removed)} stale partitions under {path}: {removed[0]}..{removed[-1]}", flush=True)


def latest_snapshot(spark, path):
    """Rows of the latest dt= partition per source under a raw snapshot dataset (securities, ticker_changes)."""
    from pyspark.sql import Window, functions as F
    df = spark.read.option("basePath", path).parquet(path)
    w = Window.partitionBy("source")
    return df.withColumn("_max", F.max("dt").over(w)).where(F.col("dt") == F.col("_max")).drop("_max")
