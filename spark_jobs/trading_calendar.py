"""#31: NYSE trading calendar + gap checks.

    spark-submit spark_jobs/trading_calendar.py build [--start 2015-01-01 --end 2027-12-31]
    spark-submit spark_jobs/trading_calendar.py check --variant yf_clean_pit --start 2022-01-01 --end 2024-12-31
    spark-submit spark_jobs/trading_calendar.py selftest

build     processed/calendar/: one row per calendar day (trade_date DATE, is_trading_day BOOLEAN), NYSE schedule from
          pandas_market_calendars (holidays and special closures included). Variant-independent; run once / yearly.
check     on processed/prices/variant_id=<id>/ (or --input prices_clean): one meta.dq_check_results row per gap
          (check `missing_days`, ticker, date_from, date_to; action `fix` if the gap policy filled it, else `warn`),
          plus `missing_days_pct` per ticker that has gaps (fails above --threshold, default 5 %) and one summary row
          with the gap count of every ticker.
selftest  synthetic prices with a 1-day and a 3-day gap -> asserts both are found.

Not named calendar.py: spark-submit puts this folder first on sys.path and would shadow the stdlib `calendar`.
"""
import datetime as dt
import sys

import pandas as pd
from pyspark.sql import functions as F

from dq import meta_log
from spark_jobs.common.gaps import find_gaps
from spark_jobs.common.job import LAKE, parser, run

CALENDAR = f"{LAKE}/processed/calendar/"
INPUTS = {"prices": "processed/prices", "prices_clean": "processed/prices_clean"}


def nyse_calendar(start, end):
    import pandas_market_calendars as mcal
    trading = set(mcal.get_calendar("NYSE").valid_days(start, end).date)
    days = pd.date_range(start, end, freq="D").date
    return pd.DataFrame({"trade_date": days, "is_trading_day": [d in trading for d in days]})


def build(spark, variant, run_id, start, end):
    cal = nyse_calendar(start, end)
    df = spark.createDataFrame(cal, "trade_date date, is_trading_day boolean")
    df.coalesce(1).sortWithinPartitions("trade_date").write.mode("overwrite").parquet(CALENDAR)
    n_trading = int(cal.is_trading_day.sum())
    print(f"  calendar {start}..{end}: {len(cal)} days, {n_trading} trading days -> {CALENDAR}")
    for y in (2022, 2023, 2024):
        print(f"  {y}: {int(cal[pd.to_datetime(cal.trade_date).dt.year == y].is_trading_day.sum())} trading days")
    return len(cal), len(cal), 0


def log_gaps(gaps, per_ticker, run_id, variant_id, dataset_id, threshold):
    """One row per gap + missing_days_pct per ticker with gaps + one summary row. Returns (n_gaps, n_days)."""
    gap_rows = gaps.orderBy("ticker", "date_from").collect()
    meta_log.log_checks([dict(run_id=run_id, variant_id=variant_id, dataset_id=dataset_id, check_name="missing_days",
                              severity="major", action="fix" if g.filled else "warn", passed=False,
                              rows_checked=None, rows_failed=g.n_days, ticker=g.ticker, date_from=g.date_from,
                              date_to=g.date_to, detail={"n_days": g.n_days, "filled": g.filled})
                         for g in gap_rows])
    counts = {r.ticker: (r.expected, r.missing) for r in per_ticker.collect()}
    with_gaps = {t: c for t, c in counts.items() if c[1] > 0}
    meta_log.log_checks([dict(run_id=run_id, variant_id=variant_id, dataset_id=dataset_id,
                              check_name="missing_days_pct", severity="major", action="warn",
                              passed=m / e < threshold, rows_checked=e, rows_failed=m, ticker=t,
                              detail={"pct": round(m / e, 4), "threshold": threshold})
                         for t, (e, m) in sorted(with_gaps.items())])
    expected, missing = sum(e for e, _ in counts.values()), sum(m for _, m in counts.values())
    meta_log.log_check(run_id, dataset_id, "missing_days_pct", "major", "warn",
                       all(m / e < threshold for e, m in counts.values()), variant_id=variant_id,
                       rows_checked=expected, rows_failed=missing,
                       detail={"tickers": len(counts), "tickers_with_gaps": len(with_gaps), "gaps": len(gap_rows),
                               "gap_days_per_ticker": {t: m for t, (_, m) in sorted(counts.items())}})
    return len(gap_rows), missing, len(counts), len(with_gaps)


def check(args):
    def body(spark, variant, run_id, start, end):
        vid = variant["variant_id"]
        path = f"{LAKE}/{INPUTS[args.input]}/variant_id={vid}/"
        prices = spark.read.parquet(path).where(F.col("trade_date").between(start, end))
        calendar = spark.read.parquet(CALENDAR)
        gaps, per_ticker = find_gaps(prices, calendar)
        dataset_id = "staging.prices" if args.input == "prices" else "staging.prices_clean"
        n_gaps, n_days, n_tickers, n_with = log_gaps(gaps, per_ticker, run_id, vid, dataset_id, args.threshold)
        print(f"  {n_tickers} tickers, {n_with} with gaps, {n_gaps} gaps, {n_days} missing trading days")
        for g in gaps.orderBy("ticker", "date_from").limit(20).collect():
            print(f"    {g.ticker:6} {g.date_from} -> {g.date_to} ({g.n_days} days, filled={g.filled})")
        rows = prices.count()
        return rows, rows, 0

    return run(f"calendar_check_{args.input}", args, body)


def selftest(spark, variant, run_id, start, end):
    cal = spark.createDataFrame(nyse_calendar(dt.date(2024, 6, 3), dt.date(2024, 6, 28)),
                                "trade_date date, is_trading_day boolean")
    days = [r.trade_date for r in cal.where("is_trading_day").orderBy("trade_date").collect()]
    drop_a = {days[3]}                       # 1-day gap
    drop_b = {days[5], days[6], days[7]}     # 3-day gap
    rows = [("AAA", d) for d in days if d not in drop_a] + [("BBB", d) for d in days if d not in drop_b] + \
           [("CCC", d) for d in days[10:]]   # late listing: not a gap
    prices = spark.createDataFrame(rows, "ticker string, trade_date date")
    gaps, per_ticker = find_gaps(prices, cal)
    got = sorted((g.ticker, g.date_from, g.date_to, g.n_days) for g in gaps.collect())
    want = [("AAA", days[3], days[3], 1), ("BBB", days[5], days[7], 3)]
    print("  gaps found:", got)
    assert got == want, (got, want)
    n_gaps, n_days, _, _ = log_gaps(gaps, per_ticker, run_id, None, "staging.prices", 0.05)
    print(f"  logged {n_gaps} missing_days rows ({n_days} days) + missing_days_pct rows to meta.dq_check_results")
    print("  selftest OK")
    return len(rows), len(rows), 0


def main(argv=None):
    mode = argv[0] if argv else (sys.argv[1] if len(sys.argv) > 1 else "")
    rest = (argv or sys.argv[1:])[1:]
    if mode == "build":
        p = parser("build processed/calendar/", variant=False)
        p.set_defaults(start=dt.date(2015, 1, 1), end=dt.date(2027, 12, 31))
        return run("calendar_build", p.parse_args(rest), build)
    if mode == "check":
        p = parser("gap check for one variant")
        p.add_argument("--input", choices=sorted(INPUTS), default="prices")
        p.add_argument("--threshold", type=float, default=0.05, help="missing_days_pct limit per ticker")
        return check(p.parse_args(rest))
    if mode == "selftest":
        p = parser("gap finder selftest", variant=False)
        p.set_defaults(start=dt.date(2024, 6, 3), end=dt.date(2024, 6, 28))
        return run("calendar_selftest", p.parse_args(rest), selftest)
    sys.exit("usage: trading_calendar.py build | check --variant ... | selftest")


if __name__ == "__main__":
    sys.exit(main())
