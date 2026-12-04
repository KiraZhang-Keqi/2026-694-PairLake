"""#30: processed/prices_clean/ -> processed/prices/ (split adjustment, returns, universe, ticker mapping, gaps).

    spark-submit spark_jobs/adjust_prices.py --variant yf_splitadj_survivors --start 2022-01-01 --end 2024-12-31
    spark-submit spark_jobs/adjust_prices.py --variant yf_clean_pit --date 2024-06-10

Job 2 of the staging pipeline (docs/contracts/staging.md). Per variant (config/variants.yml):

1. ticker_mapping   `ticker` = new symbol for rows of an old symbol **before** its change_date (raw/ticker_changes);
                    `source_ticker` keeps the raw symbol. Off: ticker = source_ticker.
                    Either way one `ticker_change` issue per change with old-symbol rows in the window (#75):
                    major, fix when mapped, warn when the two histories stay apart.
2. universe         securities = latest raw/securities snapshot (manual wins), matched on ticker or successor_ticker.
                    survivors: delisted securities dropped (logged `universe_filter`, not quarantined).
                    pit: rows after delist_date -> quarantine `after_delist`.
3. split factors    from raw/corporate_actions (latest ingestion per ticker/ex_date):
                    split_factor(t) = product of splits with ex_date > t;
                    yfinance prices are split-adjusted as of ingested_at, so the traded price is rebuilt with only the
                    splits known then: close = raw.close * prod(splits with t < ex_date <= date(ingested_at)),
                    same for open/high/low, volume / that factor.
4. adj_close        close / split_factor if split_adjust, else close.  ret_1d = adj_close / lag(adj_close) - 1.
5. price_jump       |ret_1d| > 40 %: every such row -> processed/flags/big_moves/ (with split_on_day).
                    No split that day: major, quarantine if dq_exclusions else warn.
                    Reviewed as `real_move` in config/price_jump_reviews.csv (#54): kept, warn, reason confirmed_move.
                    After a quarantined jump the next real row has ret_1d null: the move must not reappear there.
                    Split that day (raw profile): warn, reason split_not_adjusted.
5b. corporate_action every split / spin-off day (raw/corporate_actions) not already logged as a price_jump: one issue
                    per (ticker, day). fix when split_adjust (the adjustment of step 4 is the fix), warn when not.
                    Without it a spin-off (EXC -> CEG 2022-02-02: -26 % unadjusted) is adjusted silently: below the
                    40 % jump threshold, so no issue links its pairs to the adjustment.
6. gap_policy       ffill_<n>: missing trading days in runs of <= n get a filled row (previous close, volume 0,
                    is_filled, ret_1d 0). ret_1d is recomputed afterwards.
7. final checks     not_null (block), unique_key(ticker, trade_date) (block), high_low_consistent (warn).

Reads `--lookback-days` (default 30) before the write window so ret_1d and the gap policy are right on its first day.
The write window is [start, end]; with ffill_<n> it starts n trading days earlier, because a gap is only known to be
over (and <= n days long) when the next row arrives: a daily run for day t also rewrites the n trading days before t,
now including the rows filled there. Output: s3a://lake/processed/prices/variant_id=<id>/dt=<trade_date>/ (dynamic partition overwrite).
"""
import csv
import datetime as dt
import sys
from pathlib import Path

from pyspark.sql import Window, functions as F
from pyspark.sql.utils import AnalysisException

from dq import meta_log
from dq.checks import Check, Expression, NotNull, PriceJump, UniqueKey
from dq.runner import apply_checks, empty_summary, print_summary, staging_quarantine
from spark_jobs.common.gaps import find_gaps
from spark_jobs.common.job import LAKE, is_isolated_lake, latest_snapshot, parser, run, write_partitions

PRICE_BASIS = {"yfinance": "split_adjusted_at_ingest", "tiingo": "unadjusted"}
OUT_COLS = ["ticker", "source_ticker", "trade_date", "open", "high", "low", "close", "adj_close", "volume",
            "split_factor", "ret_1d", "is_filled", "variant_id", "run_id"]
JUMP = 0.4
REVIEWS_CSV = Path(__file__).resolve().parents[1] / "config" / "price_jump_reviews.csv"
VERDICTS = ("real_move", "data_error", "missing_split", "unconfirmed")


def by_ticker():
    return Window.partitionBy("ticker").orderBy("trade_date")


class SplitDayJump(PriceJump):
    """|ret_1d| > threshold on a split day: expected when splits are not adjusted (raw profile)."""

    name = "price_jump"

    def failed_spark(self, df):
        return df.where((F.abs(F.col(self.ret_col)) > self.threshold) & F.col("split_on_day"))

    def describe(self):
        return {**super().describe(), "split_on_day": True, "reason": "split_not_adjusted"}


class ConfirmedMove(PriceJump):
    """|ret_1d| > threshold that a second source confirms (config/price_jump_reviews.csv): kept."""

    name = "price_jump"

    def failed_spark(self, df):
        return df.where((F.abs(F.col(self.ret_col)) > self.threshold) & F.col("real_move") & ~F.col("split_on_day"))

    def describe(self):
        return {**super().describe(), "split_on_day": False, "reason": "confirmed_move"}


class CorporateAction(Check):
    """Split or spin-off day (split_on_day) whose return did not trip the price-jump threshold: records the adjustment
    (spin-offs and small splits move the unadjusted price < 40 %, so nothing else logs them)."""

    name = "corporate_action"
    issue_per_row = True

    def __init__(self, threshold, **kw):
        super().__init__(**kw)
        self.threshold = threshold

    def failed_spark(self, df):
        big = F.coalesce(F.abs(F.col("ret_1d")) > self.threshold, F.lit(False))
        return df.where(F.coalesce(F.col("split_on_day"), F.lit(False)) & ~big)

    def fix(self, df):
        return df  # the adjustment (step 4) already happened; this check records it

    def describe(self):
        return {"threshold": self.threshold, "reason": "adjusted" if self.action == "fix" else "not_adjusted"}

    def spark_reason(self):
        return F.format_string("split/spin-off day, split_factor %.4f, ret_1d %+.4f",
                               F.col("split_factor"), F.coalesce(F.col("ret_1d"), F.lit(float("nan"))))


class UniverseFilter(Check):
    """survivors mode: rows of delisted securities are removed by design; logged, not quarantined."""

    name = "universe_filter"

    def failed_spark(self, df):
        return df.where(F.coalesce(F.col("is_delisted"), F.lit(False)))

    def describe(self):
        return {"universe_mode": "survivors", "reason": "security is delisted"}


def securities_lookup(spark):
    """(key, security_ticker, is_delisted, delist_date): one row per symbol, also successor symbols; manual wins."""
    sec = latest_snapshot(spark, f"{LAKE}/raw/securities/")
    sec = sec.withColumn("prio", F.when(F.col("source") == "manual", 0).otherwise(1))
    keys = (sec.select(F.col("ticker").alias("key"), "ticker", "is_delisted", "delist_date", "prio")
            .unionByName(sec.where(F.col("successor_ticker").isNotNull())
                         .select(F.col("successor_ticker").alias("key"), "ticker", "is_delisted", "delist_date", "prio")))
    w = Window.partitionBy("key").orderBy("prio")
    return (keys.withColumn("_rn", F.row_number().over(w)).where("_rn = 1")
            .select("key", F.col("ticker").alias("security_ticker"), "is_delisted", "delist_date"))


def log_ticker_changes(spark, win, run_id, vid, mapped, rows_checked):
    """#75: one `ticker_change` issue per known symbol change (raw/ticker_changes) with rows of the old symbol before
    its change_date in the window. With ticker_mapping on the rows were relabelled to the new symbol, so the
    security has one continuous history: action `fix`. Off: old and new symbol stay two shorter histories and pairs
    with the new symbol lose the years before the change: action `warn`. Logged with the new symbol as ticker, so
    dq/impact.py links the issue to that security's pairs. No ticker-change list ingested yet: nothing is logged."""
    try:
        ch = latest_snapshot(spark, f"{LAKE}/raw/ticker_changes/").select("old_ticker", "new_ticker", "change_date")
    except AnalysisException:
        return
    hits = (win.join(F.broadcast(ch), (win.source_ticker == ch.old_ticker) & (win.trade_date < ch.change_date))
            .groupBy("old_ticker", "new_ticker", "change_date")
            .agg(F.count(F.lit(1)).alias("rows"), F.min("trade_date").alias("d0"), F.max("trade_date").alias("d1"))
            .orderBy("new_ticker").collect())
    action = "fix" if mapped else "warn"
    if not hits:
        meta_log.log_check(run_id, "staging.prices", "ticker_change", "major", action, True, variant_id=vid,
                           rows_checked=rows_checked, rows_failed=0)
        return
    for h in hits:
        meta_log.log_check(
            run_id, "staging.prices", "ticker_change", "major", action, False, variant_id=vid,
            rows_checked=rows_checked, rows_failed=h.rows, ticker=h.new_ticker, date_from=h.d0, date_to=h.d1,
            detail={"old_ticker": h.old_ticker, "new_ticker": h.new_ticker, "change_date": str(h.change_date),
                    "mapped": mapped,
                    "effect": f"{h.old_ticker} rows relabelled {h.new_ticker}: one continuous history" if mapped
                    else f"{h.old_ticker} and {h.new_ticker} kept apart: {h.new_ticker} history starts {h.change_date}"})


def real_moves(spark, path=None):
    """(ticker, trade_date) of the jumps reviewed as real market moves."""
    path = Path(path or REVIEWS_CSV)
    rows = []
    if path.exists():
        with open(path, newline="") as f:
            for r in csv.DictReader(f):
                if r["verdict"] not in VERDICTS:
                    raise ValueError(f"{path.name}: bad verdict {r['verdict']!r} for {r['ticker']} {r['trade_date']}")
                if r["verdict"] == "real_move":
                    rows.append((r["ticker"], dt.date.fromisoformat(r["trade_date"])))
    return spark.createDataFrame(rows, "ticker string, trade_date date").withColumn("real_move", F.lit(True))


def blank_after_jump(df, quarantined):
    """ret_1d null on the first real row after a quarantined jump: the return would span the removed row."""
    w = by_ticker().rowsBetween(Window.unboundedPreceding, -1)
    df = df.withColumn("_prev", F.last(F.when(~F.col("is_filled"), F.col("trade_date")), ignorenulls=True).over(w))
    q = quarantined.select(F.col("ticker").alias("_qt"), F.col("trade_date").alias("_qd"))
    hit = (df.where(~F.col("is_filled"))
           .join(F.broadcast(q), (F.col("ticker") == F.col("_qt")) & (F.col("_qd") > F.col("_prev"))
                 & (F.col("_qd") < F.col("trade_date")))
           .select("ticker", "trade_date").distinct().withColumn("_span", F.lit(True)))
    return (df.join(hit, ["ticker", "trade_date"], "left")
            .withColumn("ret_1d", F.when(F.col("_span"), F.lit(None).cast("double")).otherwise(F.col("ret_1d")))
            .drop("_prev", "_span"))


def split_events(spark):
    ca = spark.read.option("basePath", f"{LAKE}/raw/corporate_actions/").parquet(f"{LAKE}/raw/corporate_actions/")
    w = Window.partitionBy("ticker", "ex_date").orderBy(F.col("ingested_at").desc())
    return (ca.where(F.col("action_type") == "split").withColumn("_rn", F.row_number().over(w)).where("_rn = 1")
            .select(F.col("ticker").alias("s_ticker"), "ex_date", F.col("value").alias("ratio")))


def with_split_factors(df, splits, basis):
    """Adds split_factor, known_factor, split_on_day (joined on source_ticker)."""
    prod = lambda cond: F.aggregate(F.collect_list(F.when(cond, F.col("ratio"))), F.lit(1.0), lambda a, x: a * x)
    keys = ["source_ticker", "trade_date", "ingested_at"]
    j = df.select(*keys).distinct().join(splits, F.col("source_ticker") == F.col("s_ticker"), "left")
    after = F.col("ex_date") > F.col("trade_date")
    known = after & (F.col("ex_date") <= F.to_date("ingested_at")) if basis == "split_adjusted_at_ingest" else F.lit(False)
    factors = j.groupBy(*keys).agg(prod(after).alias("split_factor"), prod(known).alias("known_factor"),
                                   F.max(F.col("ex_date") == F.col("trade_date")).alias("split_on_day"))
    return df.join(factors, keys, "left").fillna({"split_on_day": False})


def fill_gaps(df, calendar, max_days):
    """ffill_<n>: add is_filled rows for gaps of <= max_days trading days (previous close, volume 0)."""
    gaps, _ = find_gaps(df, calendar)
    days = calendar.where("is_trading_day").select("trade_date")
    stubs = (gaps.where(F.col("n_days") <= max_days)
             .join(days, (days.trade_date >= F.col("date_from")) & (days.trade_date <= F.col("date_to")))
             .select("ticker", "trade_date"))
    if not stubs.take(1):
        return df.withColumn("is_filled", F.lit(False)), 0
    real = df.withColumn("is_filled", F.lit(False))
    stub_rows = stubs.select(*[F.col(c) if c in ("ticker", "trade_date") else F.lit(None).cast(t).alias(c)
                               for c, t in real.dtypes]).withColumn("is_filled", F.lit(True))
    both = real.unionByName(stub_rows)
    w = by_ticker().rowsBetween(Window.unboundedPreceding, Window.currentRow)
    prev = lambda c: F.last(c, ignorenulls=True).over(w)
    filled = both.select(
        *[F.when(F.col("is_filled"), prev("close")).otherwise(F.col(c)).alias(c) if c in ("open", "high", "low")
          else F.when(F.col("is_filled"), F.lit(0).cast("bigint")).otherwise(F.col(c)).alias(c) if c == "volume"
          else F.when(F.col("is_filled"), F.lit(False)).otherwise(F.col(c)).alias(c) if c == "split_on_day"
          else F.when(F.col("is_filled"), prev(c)).otherwise(F.col(c)).alias(c)
          if c not in ("ticker", "trade_date", "is_filled") else F.col(c)
          for c in both.columns])
    return filled, stubs.count()


def main(argv=None):
    p = parser(__doc__.splitlines()[0])
    p.add_argument("--lookback-days", type=int, default=30)
    p.add_argument("--disable-dq", action="store_true", help="skip DQ checks for an isolated experiment")
    args = p.parse_args(argv)
    if args.disable_dq and not is_isolated_lake(LAKE):
        p.error("--disable-dq requires a PAIRLAKE_LAKE_ROOT under s3a://lake/tmp/")

    def body(spark, variant, run_id, start, end):
        vid, source = variant["variant_id"], variant["source"]
        soft = "quarantine" if variant["dq_exclusions"] else "warn"
        if args.disable_dq and (variant["dq_exclusions"] or variant["gap_policy"] != "none"
                                or variant["universe_mode"] != "survivors"):
            raise ValueError("--disable-dq requires survivors, dq_exclusions=false, and gap_policy=none")
        quarantine = staging_quarantine(vid)
        fill_days, calendar = 0, None
        if variant["gap_policy"].startswith("ffill_"):
            fill_days = int(variant["gap_policy"].split("_")[1])
            calendar = spark.read.parquet(f"{LAKE}/processed/calendar/")
            before = (calendar.where(F.col("is_trading_day") & (F.col("trade_date") < start))
                      .orderBy(F.col("trade_date").desc()).limit(fill_days).collect())
            start = min([r.trade_date for r in before], default=start)
            print(f"  write window {start}..{end} (gap policy {variant['gap_policy']})", flush=True)
        read_from = start - dt.timedelta(days=args.lookback_days)
        in_window = F.col("trade_date").between(start, end)

        df = (spark.read.parquet(f"{LAKE}/processed/prices_clean/variant_id={vid}/")
              .where(F.col("trade_date").between(read_from, end))
              .select("ticker", "trade_date", "open", "high", "low", "close", "volume", "ingested_at")
              .withColumnRenamed("ticker", "source_ticker"))
        rows_in = df.where(in_window).count()
        clear = (start, end) if rows_in else None  # nothing read is no evidence that older output is wrong: keep it

        # 1. ticker mapping: only before change_date, so a later reuse of the old symbol is never mapped
        if variant["ticker_mapping"]:
            ch = latest_snapshot(spark, f"{LAKE}/raw/ticker_changes/").select("old_ticker", "new_ticker", "change_date")
            df = (df.join(F.broadcast(ch), (df.source_ticker == ch.old_ticker) & (df.trade_date < ch.change_date), "left")
                  .withColumn("ticker", F.coalesce("new_ticker", "source_ticker"))
                  .drop("old_ticker", "new_ticker", "change_date"))
        else:
            df = df.withColumn("ticker", F.col("source_ticker"))
        n_mapped = df.where(F.col("ticker") != F.col("source_ticker")).count()
        log_ticker_changes(spark, df.where(in_window), run_id, vid, variant["ticker_mapping"], rows_in)

        # 2. universe
        sec = securities_lookup(spark)
        df = df.join(F.broadcast(sec), df.ticker == sec.key, "left").drop("key")
        unknown = [r.ticker for r in df.where(F.col("security_ticker").isNull()).select("ticker").distinct().collect()]
        if not args.disable_dq:
            meta_log.log_check(run_id, "staging.prices", "security_unknown", "minor", "warn", not unknown,
                               variant_id=vid, rows_checked=None, rows_failed=len(unknown),
                               detail={"tickers": sorted(unknown)})

        # 3. split factors + traded (unadjusted) prices
        df = with_split_factors(df, split_events(spark), PRICE_BASIS[source])
        k = F.col("known_factor")
        df = df.select(
            "ticker", "source_ticker", "trade_date",
            *[(F.col(c) * k).alias(c) for c in ("open", "high", "low", "close")],
            F.round(F.col("volume") / k).cast("bigint").alias("volume"),
            "split_factor", "split_on_day", "ingested_at", "is_delisted", "delist_date", "security_ticker")

        # 4. adj_close + first ret_1d
        adj = F.col("close") / F.col("split_factor") if variant["split_adjust"] else F.col("close")
        df = (df.withColumn("adj_close", adj)
              .withColumn("ret_1d", F.col("adj_close") / F.lag("adj_close").over(by_ticker()) - 1)
              .withColumn("variant_id", F.lit(vid)).withColumn("run_id", F.lit(run_id))
              .withColumn("dt", F.col("trade_date").cast("string"))
              .join(F.broadcast(real_moves(spark)), ["ticker", "trade_date"], "left").fillna({"real_move": False})
              .withColumn("_exempt", F.col("split_on_day") | F.col("real_move")).cache())
        # lookback rows: used for lag / gaps, never written. Rows an earlier run quarantined are left out, so a daily
        # run sees the same history as a run over the full window.
        jump = F.lit(False)
        if variant["dq_exclusions"]:
            jump = F.coalesce((F.abs("ret_1d") > JUMP) & ~F.col("_exempt"), F.lit(False))
        bad = jump
        if variant["dq_exclusions"]:
            if variant["universe_mode"] == "pit":
                bad = bad | (F.col("trade_date") > F.col("delist_date"))
        context = df.where(~in_window & ~F.coalesce(bad, F.lit(False)))
        win = df.where(in_window)
        quarantined_jumps = df.where(jump).select("ticker", "trade_date")

        # 2b. universe on the window (before jumps: a security outside the variant raises no jump issues)
        checks = [UniqueKey(["ticker", "trade_date"], order_by="_native", severity="major", action="fix")]
        if variant["universe_mode"] == "survivors":
            checks.append(UniverseFilter(severity="minor", action="warn"))
        else:
            checks.append(Expression(
                "after_delist", spark_condition=lambda: F.col("trade_date") > F.col("delist_date"),
                spark_reason=lambda: F.format_string("trade_date %s > delist_date %s of %s", F.col("trade_date").cast("string"),
                                                     F.col("delist_date").cast("string"), F.col("security_ticker")),
                severity="major", action=soft))
        win = win.withColumn("_native", (F.col("ticker") == F.col("source_ticker")).cast("int"))
        if args.disable_dq:
            summary = empty_summary(rows_in)
            dropped_by_universe = win.where(F.coalesce(F.col("is_delisted"), F.lit(False))).count()
        else:
            win, summary = apply_checks(win, checks, run_id=run_id, dataset_id="staging.prices", variant_id=vid,
                                        quarantine=quarantine, window=clear)
            dropped_by_universe = next(r["rows_failed"] for r in summary["results"] if r["check"] in
                                       ("universe_filter", "after_delist"))
        if variant["universe_mode"] == "survivors":  # removed by design: logged above (warn), no quarantine file
            win = win.where(~F.coalesce(F.col("is_delisted"), F.lit(False)))
        win = win.localCheckpoint()  # materialize: every later check would otherwise recompute the whole lineage

        # 5. big moves file: every |ret_1d| > 40 % that is still in the variant, split or not; then the jump checks
        big = (win.where(F.abs("ret_1d") > JUMP).withColumn("is_filled", F.lit(False))
               .select(*OUT_COLS, "split_on_day", "dt"))
        n_big = big.count()
        write_partitions(big, f"{LAKE}/processed/flags/big_moves/variant_id={vid}/", window=clear)
        if args.disable_dq:
            s_jump = empty_summary()
        else:
            win, s_jump = apply_checks(win, [PriceJump(JUMP, exempt_col="_exempt", severity="major", action=soft),
                                             ConfirmedMove(JUMP, severity="minor", action="warn"),
                                             SplitDayJump(JUMP, severity="major", action="warn"),
                                             CorporateAction(JUMP, severity="major",
                                                             action="fix" if variant["split_adjust"] else "warn")],
                                       run_id=run_id, dataset_id="staging.prices", variant_id=vid, quarantine=quarantine,
                                       window=clear)
        summary["results"] += s_jump["results"]
        rows_q = summary["rows_quarantined"] + s_jump["rows_quarantined"]
        win = win.localCheckpoint()

        # 6. gap policy on window + lookback, then final ret_1d
        cols = [c for c in win.columns if c != "_native"]
        allrows = win.select(*cols).unionByName(context.select(*cols)
                                                .join(win.select("ticker").distinct(), "ticker", "left_semi"))
        if fill_days:
            allrows = fill_gaps(allrows, calendar, fill_days)[0]
        else:
            allrows = allrows.withColumn("is_filled", F.lit(False))
        out = (allrows.withColumn("ret_1d", F.when(F.col("is_filled"), F.lit(0.0))
                                  .otherwise(F.col("adj_close") / F.lag("adj_close").over(by_ticker()) - 1))
               .withColumn("dt", F.col("trade_date").cast("string"))
               .withColumn("variant_id", F.lit(vid)).withColumn("run_id", F.lit(run_id)))
        out = (blank_after_jump(out, quarantined_jumps)
               .where(in_window).select(*OUT_COLS, "dt").localCheckpoint())

        # 7. final checks on the output
        final = [NotNull([c for c in OUT_COLS if c != "ret_1d"], severity="critical", action="block"),
                 UniqueKey(["ticker", "trade_date"], severity="critical", action="block"),
                 Expression("high_low_consistent",
                            spark_condition=lambda: (F.col("low") > F.least("open", "close"))
                            | (F.col("high") < F.greatest("open", "close")),
                            severity="minor", action="warn")]
        if args.disable_dq:
            s2 = empty_summary()
        else:
            out, s2 = apply_checks(out, final, run_id=run_id, dataset_id="staging.prices", variant_id=vid)
        summary["results"] += s2["results"]
        print_summary(summary)
        rows_out, n_filled = out.count(), out.where("is_filled").count()
        write_partitions(out, f"{LAKE}/processed/prices/variant_id={vid}/", window=clear)
        print(f"  mapped rows {n_mapped} | universe rows removed {dropped_by_universe} | big moves {n_big} | "
              f"filled rows {n_filled} | unknown securities {len(unknown)}")
        return rows_in, rows_out, rows_q

    return run("adjust_prices", args, body)


if __name__ == "__main__":
    sys.exit(main())
