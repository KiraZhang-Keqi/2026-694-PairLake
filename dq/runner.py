"""#25: run checks, apply their action, log every result through dq/meta_log.py.

    from dq.runner import apply_checks, DQBlocked, staging_quarantine
    df, summary = apply_checks(df, checks, run_id=run_id, dataset_id="staging.prices", variant_id=v,
                               quarantine=staging_quarantine(v))

Actions (docs/contracts/warehouse.md, CONTRIBUTING.md):
  block       failed -> log, then raise DQBlocked (the job ends its run as `blocked` and exits 2)
  quarantine  failed rows -> quarantine path with dq_* columns, removed from the returned DataFrame
  fix         check.fix(df) applied (e.g. unique_key keeps the latest ingested_at), rows removed are counted
  warn        log only

Logging: a passing check writes one row (ticker null). A failing row-level check writes one row per ticker
with the failed date range (date_from/date_to), so every failure is an issue #69 can link to pairs; checks with
`issue_per_row` (price_jump) write one row per (ticker, trade_date) instead.
Quarantined rows carry dq_result_id = that row's result_id.
"""
import os

import pandas as pd

from dq import meta_log
from dq.checks import is_spark

LAKE = os.getenv("PAIRLAKE_LAKE_ROOT", "s3a://lake").rstrip("/")


class DQBlocked(Exception):
    def __init__(self, check, result):
        super().__init__(f"{check.name} failed ({result.rows_failed}/{result.rows_checked} rows) -> block: "
                         f"{result.detail}")
        self.check, self.result = check, result


def raw_quarantine(dataset, source, ingest_dt):
    """quarantine/raw/<dataset>/source=<source>/dt=<ingestion date>/<check_name>/ (raw.md)."""
    root = LAKE.replace("s3a://", "s3://", 1)
    return lambda check: f"{root}/quarantine/raw/{dataset}/source={source}/dt={ingest_dt}/{check.name}/"


def staging_quarantine(variant_id):
    """quarantine/staging/variant_id=<id>/check=<check_name>/ partitioned by dt=trade_date (staging.md)."""
    return lambda check: f"{LAKE}/quarantine/staging/variant_id={variant_id}/check={check.name}/"


def _per_row(check, failed, date_col):
    return check.issue_per_row and failed is not None and date_col in failed.columns


def _groups(check, failed, ticker_col, date_col):
    """[(ticker, date_from, date_to, rows)] for the failed rows of a row-level check."""
    if failed is None:
        return [(None, None, None, 0)]
    per_row = _per_row(check, failed, date_col)
    if is_spark(failed):
        from pyspark.sql import functions as F
        cols = failed.columns
        if ticker_col not in cols:
            return [(None, None, None, failed.count())]
        agg = failed.groupBy(ticker_col, *([date_col] if per_row else [])).agg(
            *( [F.min(date_col).alias("f"), F.max(date_col).alias("t")] if date_col in cols
               else [F.lit(None).alias("f"), F.lit(None).alias("t")]),
            F.count(F.lit(1)).alias("n")).collect()
        return [(r[ticker_col], r["f"], r["t"], r["n"]) for r in agg]
    if ticker_col not in failed.columns:
        return [(None, None, None, len(failed))]
    if per_row:
        return [(t, d, d, n) for (t, d), n in failed.groupby([ticker_col, date_col], dropna=False).size().items()]
    g = failed.groupby(ticker_col, dropna=False)
    dates = g[date_col].agg(["min", "max"]) if date_col in failed.columns else None
    return [(t, None if dates is None else dates.loc[t, "min"], None if dates is None else dates.loc[t, "max"], n)
            for t, n in g.size().items()]


def _reason(check):
    d = check.describe()
    if check.name == "not_null":
        return f"null in {','.join(d['columns'])}"
    if "columns" in d or getattr(check, "spark_reason", None):  # the offending values are appended per row
        return check.name
    return f"{check.name}: {d}" if d else check.name


def _with_dq_columns(check, failed, groups, ids, ticker_col, date_col):
    """failed rows + dq_* columns; dq_result_id = the issue row of the failed row's group."""
    per_row = _per_row(check, failed, date_col)
    now = pd.Timestamp.now(tz="UTC")
    reason = _reason(check)
    if is_spark(failed):
        from pyspark.sql import functions as F
        spark = failed.sparkSession
        m = spark.createDataFrame([(g[0], g[1] if per_row else None, int(i)) for g, i in zip(groups, ids)],
                                  "_t string, _d date, dq_result_id bigint")
        on = [F.col(ticker_col).eqNullSafe(F.col("_t"))]  # a null ticker keeps its issue id too
        if per_row:
            on.append(F.col(date_col).eqNullSafe(F.col("_d")))
        cols = [c for c in check.describe().get("columns", []) if c in failed.columns]
        detail = F.concat_ws(", ", *[F.concat(F.lit(f"{c} = "), F.coalesce(F.col(c).cast("string"), F.lit("null")))
                                      for c in cols]) if cols else F.lit("")
        if getattr(check, "spark_reason", None):
            detail = check.spark_reason()
        return (failed.join(F.broadcast(m), on, "left").drop("_t", "_d")
                .withColumn("dq_check", F.lit(check.name))
                .withColumn("dq_reason", F.concat_ws(": ", F.lit(reason), detail))
                .withColumn("dq_severity", F.lit(check.severity))
                .withColumn("quarantined_at", F.lit(now.to_pydatetime()).cast("timestamp")))
    out = failed.copy()
    out["dq_check"], out["dq_reason"], out["dq_severity"] = check.name, reason, check.severity
    if ticker_col not in out:
        out["dq_result_id"] = None
    elif per_row:
        by_key = {(g[0], g[1]): i for g, i in zip(groups, ids)}
        out["dq_result_id"] = pd.array([by_key.get(k) for k in zip(out[ticker_col], out[date_col])], dtype="Int64")
    else:
        out["dq_result_id"] = out[ticker_col].map({g[0]: i for g, i in zip(groups, ids)}).astype("Int64")
    out["quarantined_at"] = now
    return out


def _write_quarantine(df, path, partition_col):
    if is_spark(df):
        (df.write.mode("overwrite").option("partitionOverwriteMode", "dynamic")
         .partitionBy(partition_col).parquet(path))
        return path
    from ingestion.common import s3
    fs = s3()
    file = f"{path.removeprefix('s3://').rstrip('/')}/part-0.parquet"
    with fs.open(file, "wb") as f:
        df.to_parquet(f, index=False)
    return f"s3://{file}"


def _drop(df, failed, key_cols):
    if is_spark(df):
        from pyspark.sql import functions as F
        keys = failed.select(*key_cols).distinct().alias("q")
        cond = [F.col(f"d.{c}").eqNullSafe(F.col(f"q.{c}")) for c in key_cols]  # null trade_date must match too
        return df.alias("d").join(keys, cond, "left_anti")
    return df.drop(index=failed.index)


def empty_summary(rows_in=None):
    return {"rows_in": rows_in, "rows_quarantined": 0, "rows_fixed": 0, "results": []}


def apply_checks(df, checks, *, run_id, dataset_id, variant_id=None, quarantine=None, ticker_col="ticker",
                 date_col="trade_date", key_cols=("ticker", "trade_date"), partition_col="dt", window=None):
    """Run checks in order on df; returns (df after quarantine/fix, summary dict). Raises DQBlocked.
    window=(start, end) (Spark): quarantine partitions of that window that a check no longer fills are removed."""
    summary = empty_summary()
    for check in checks:
        res = check.run(df)
        if summary["rows_in"] is None:
            summary["rows_in"] = res.rows_checked
        action = check.action if not res.passed else "warn"
        base = dict(run_id=run_id, dataset_id=dataset_id, variant_id=variant_id, check_name=check.name,
                    severity=check.severity, action=action, rows_checked=res.rows_checked)
        if res.passed:
            ids = meta_log.log_checks([dict(base, passed=True, rows_failed=res.rows_failed, detail=res.detail)])
        else:
            groups = _groups(check, res.failed_rows if check.row_level else None, ticker_col, date_col)
            qpath = quarantine(check) if (action == "quarantine" and quarantine) else None
            ids = meta_log.log_checks([
                dict(base, passed=False, rows_failed=n if check.row_level else res.rows_failed, ticker=t,
                     date_from=f, date_to=to, detail=res.detail, quarantine_path=qpath)
                for t, f, to, n in groups])
            if action == "block":
                raise DQBlocked(check, res)
            if action == "quarantine" and check.row_level:
                if qpath:
                    _write_quarantine(_with_dq_columns(check, res.failed_rows, groups, ids, ticker_col, date_col),
                                      qpath, partition_col)
                df = _drop(df, res.failed_rows, key_cols)
                summary["rows_quarantined"] += res.rows_failed
            elif action == "fix":
                before = res.rows_checked
                df = check.fix(df)
                summary["rows_fixed"] += before - (df.count() if is_spark(df) else len(df))
        if window and quarantine and check.action == "quarantine" and check.row_level and is_spark(df):
            from spark_jobs.common.partitions import clear_stale_partitions, days_in
            clear_stale_partitions(df.sparkSession, quarantine(check), *window,
                                   keep=set() if res.passed else days_in(res.failed_rows, partition_col))
        summary["results"].append({"check": check.name, "passed": res.passed, "action": action,
                                   "rows_failed": res.rows_failed, "result_ids": ids})
    return df, summary


def print_summary(summary):
    for r in summary["results"]:
        print(f"  {'PASS' if r['passed'] else 'FAIL'} {r['check']:<22} action={r['action']:<10} "
              f"rows_failed={r['rows_failed']}")
    print(f"  rows_in={summary['rows_in']} quarantined={summary['rows_quarantined']} fixed={summary['rows_fixed']}")
