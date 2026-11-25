"""#25: raw-layer checks on one ingestion of raw/prices (docs/contracts/raw.md "Checks at this layer").

    python -m dq.raw_checks --stage schema  --source yfinance --dt 2026-10-20   # DAG task validate_schema
    python -m dq.raw_checks --stage quality --source yfinance --dt 2026-10-20   # DAG task quality_checks_raw

schema   per file (= download batch): schema_matches (critical, block; the file is copied to quarantine),
         row_count_gt(0) (major, block)
quality  all files of the dt: not_null(ticker, trade_date) (critical, quarantine), unique_key(ticker, trade_date)
         (minor, warn: two windows in one dt may overlap, staging keeps the latest), value_between(volume >= 0)
         (minor, warn), high_low_consistent (minor, warn), failed_tickers_pct < 2 % of --tickers-file (minor, warn)

Raw files are never changed (append-only); quarantined rows are copied to
s3://lake/quarantine/raw/prices/source=<src>/dt=<dt>/<check>/ and excluded again by staging's hard checks.

Exit codes: 0 ok (warnings allowed), 1 error, 2 blocked.
"""
import sys

import pandas as pd
import pyarrow.parquet as pq

from dq import meta_log
from dq.checks import Check, CheckResult, Expression, NotNull, RowCountGt, SchemaMatches, UniqueKey, ValueBetween
from dq.runner import DQBlocked, apply_checks, print_summary, raw_quarantine
from ingestion.common import BUCKET, DEV_UNIVERSE, base_parser, ingestion_date, log, read_tickers, s3
from ingestion.prices import SCHEMA
from ingestion.prices import trading_days

EXPECTED = {f.name: str(f.type) for f in SCHEMA}


class FailedTickersPct(Check):
    name = "failed_tickers_pct"
    row_level = False

    def __init__(self, universe, threshold=0.02, **kw):
        super().__init__(**kw)
        self.universe, self.threshold = set(universe), threshold

    def run(self, df):
        missing = sorted(self.universe - set(df["ticker"].dropna()))
        pct = len(missing) / max(len(self.universe), 1)
        return CheckResult(pct < self.threshold, len(self.universe), len(missing), None,
                           {"missing": missing, "pct": round(pct, 4), "threshold": self.threshold})


def schema_stage(files, fs, run_id, dataset_id, quarantine):
    rows = 0
    for f in files:
        try:
            table = pq.read_table(f, filesystem=fs)
        except Exception as e:
            check = SchemaMatches(EXPECTED, severity="critical", action="block")
            result = CheckResult(False, 0, 1, None,
                                 {"parquet_error": repr(e), "file": f})
            meta_log.log_check(
                run_id, dataset_id, "schema_matches", "critical", "block", False,
                rows_checked=0, rows_failed=1, detail=result.detail,
                quarantine_path=quarantine(check),
            )
            dest = quarantine(check).removeprefix("s3://") + f.rsplit("/", 1)[1]
            fs.copy(f, dest)
            log.error("corrupt/unreadable Parquet %s -> copied to s3://%s", f, dest)
            raise DQBlocked(check, result)
        checks = [SchemaMatches(EXPECTED, severity="critical", action="block"),
                  RowCountGt(0, severity="major", action="block")]
        try:
            _, summary = apply_checks(table, checks, run_id=run_id, dataset_id=dataset_id)
        except DQBlocked as e:
            if e.check.name == "schema_matches":  # keep the file as received next to the reason
                dest = quarantine(e.check).removeprefix("s3://") + f.rsplit("/", 1)[1]
                fs.copy(f, dest)
                log.error("schema mismatch in %s -> copied to s3://%s", f, dest)
            raise
        rows += table.num_rows
        log.info("schema ok: %s (%d rows)", f.rsplit("/", 1)[1], table.num_rows)
    return rows, 0


def quality_stage(files, fs, run_id, dataset_id, quarantine, universe):
    df = pd.concat([pq.read_table(f, filesystem=fs).to_pandas() for f in files], ignore_index=True)
    checks = [
        NotNull(["ticker", "trade_date"], severity="critical", action="quarantine"),
        UniqueKey(["ticker", "trade_date"], severity="minor", action="warn"),
        ValueBetween("volume", low=0, severity="minor", action="warn"),
        Expression("high_low_consistent",
                   pandas_mask=lambda d: (d["low"] > d[["open", "close"]].min(axis=1))
                   | (d["high"] < d[["open", "close"]].max(axis=1)),
                   severity="minor", action="warn"),
        FailedTickersPct(universe, severity="minor", action="warn"),
    ]
    out, summary = apply_checks(df, checks, run_id=run_id, dataset_id=dataset_id, quarantine=quarantine)
    print_summary(summary)
    return len(out), summary["rows_quarantined"]


def holiday_no_data(day):
    """A no-file window is successful on a holiday but blocked on a trading day."""
    return trading_days(day, day) == 0


def verified_holiday_detail(run_id, source, day):
    """Check extraction metadata: an holiday is accepted only when extraction recorded no batch/API errors."""
    from dq import meta_log

    task_id = f"prices_{source}"
    with meta_log.connect().cursor() as cur:
        cur.execute(
            """SELECT run_id FROM meta.pipeline_runs
               WHERE dag_id = 'pairlake_daily'
                 AND task_id = %s
                 AND logical_date = %s
                 AND status = 'success'
               ORDER BY started_at DESC LIMIT 1""",
            (task_id, day),
        )
        row = cur.fetchone()
    if not row:
        return None
    extraction_run_id = row[0]
    with meta_log.connect().cursor() as cur:
        cur.execute(
            """SELECT detail FROM meta.dq_check_results
               WHERE run_id = %s
                 AND check_name = 'failed_tickers_pct'
               ORDER BY checked_at DESC LIMIT 1""",
            (extraction_run_id,),
        )
        detail_row = cur.fetchone()
    if not detail_row:
        return None
    detail = detail_row[0]
    if not isinstance(detail, dict):
        return None
    if detail.get("expected_zero_rows") is not True:
        return None
    if detail.get("trading_days") != 0:
        return None
    window = detail.get("window")
    if window != [day, day] and window != [day.isoformat(), day.isoformat()]:
        return None
    if detail.get("rate_limit_errors", 0) != 0:
        return None
    reasons = detail.get("reasons", {})
    if not isinstance(reasons, dict):
        return None
    if any(reason != "no rows in window" for reason in reasons.values()):
        return None
    return detail


def pure_verified_holiday(detail, day):
    """Pure predicate used by unit tests; no database or network access."""
    if not isinstance(detail, dict) or detail.get("expected_zero_rows") is not True:
        return False
    if detail.get("trading_days") != 0 or detail.get("rate_limit_errors", 0) != 0:
        return False
    window = detail.get("window")
    if window not in ([day, day], [day.isoformat(), day.isoformat()]):
        return False
    reasons = detail.get("reasons", {})
    return isinstance(reasons, dict) and all(reason == "no rows in window" for reason in reasons.values())


def main(argv=None):
    p = base_parser(__doc__.splitlines()[0])
    p.add_argument("--stage", choices=["schema", "quality", "all"], default="all")
    p.add_argument("--source", default="yfinance")
    p.add_argument("--tickers-file", default=str(DEV_UNIVERSE))
    args = p.parse_args(argv)

    day = ingestion_date(args)
    dataset_id = f"raw.prices.{args.source}"
    fs = s3()
    files = sorted(fs.glob(f"{BUCKET}/raw/prices/source={args.source}/dt={day}/*.parquet"))
    run_id = meta_log.log_run_start(f"raw_checks_{args.stage}_{args.source}", logical_date=day, run_id=args.run_id)
    log.info("run_id=%s dt=%s files=%d", run_id, day, len(files))
    quarantine = raw_quarantine("prices", args.source, day)
    try:
        if not files:
            detail = verified_holiday_detail(run_id, args.source, day) if holiday_no_data(day) else None
            if detail:
                meta_log.log_check(
                    run_id,
                    dataset_id,
                    "row_count_gt",
                    "major",
                    "warn",
                    True,
                    rows_checked=0,
                    rows_failed=0,
                    detail={"reason": "NYSE holiday; no trading day and no raw files expected", "dt": day.isoformat()},
                )
                meta_log.log_run_end(
                    run_id,
                    rows_in=0,
                    rows_out=0,
                    rows_quarantined=0,
                    status="success",
                )
                log.info("no raw files for holiday dt=%s: downstream work will have no rows", day)
                return 0
            raise DQBlocked(RowCountGt(0), CheckResult(False, 0, 1, None, {"files": 0}))
        rows_in = rows_out = rows_q = 0
        if args.stage in ("schema", "all"):
            rows_in, _ = schema_stage(files, fs, run_id, dataset_id, quarantine)
            rows_out = rows_in
        if args.stage in ("quality", "all"):
            rows_out, rows_q = quality_stage(files, fs, run_id, dataset_id, quarantine,
                                             read_tickers(args.tickers_file))
            rows_in = rows_in or rows_out + rows_q
        meta_log.log_run_end(run_id, rows_in=rows_in, rows_out=rows_out, rows_quarantined=rows_q, status="success")
        return 0
    except DQBlocked as e:
        if not files:  # nothing was logged yet
            meta_log.log_check(run_id, dataset_id, "row_count_gt", "major", "block", False, rows_checked=0,
                               rows_failed=1, detail={"files": 0})
        log.error("BLOCKED: %s", e)
        meta_log.log_run_end(run_id, status="blocked", error=str(e))
        return 2
    except Exception as e:
        meta_log.log_run_end(run_id, status="failed", error=repr(e))
        raise


if __name__ == "__main__":
    sys.exit(main())
