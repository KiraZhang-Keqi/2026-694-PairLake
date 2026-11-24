"""Gap detection against the NYSE calendar (#31), shared by trading_calendar.py check and adjust_prices.py (#30).

A gap is a run of consecutive NYSE trading days between a ticker's first and last real row with no real row
(docs/contracts/staging.md "Missing days"). Days before the first row (late IPO) are not gaps. Rows created by a
gap policy (`is_filled = true`) count as missing, so a filled gap is still reported, with filled = true.
"""
from pyspark.sql import Window, functions as F


def trading_days(calendar):
    """calendar (trade_date, is_trading_day) -> trading days with a running index `idx`."""
    return (calendar.where("is_trading_day").select("trade_date")
            .withColumn("idx", F.row_number().over(Window.orderBy("trade_date"))))


def expected_days(prices, calendar):
    """(ticker, trade_date, idx) for every trading day between the ticker's first and last real row."""
    real = prices.where(~F.col("is_filled")) if "is_filled" in prices.columns else prices
    bounds = real.groupBy("ticker").agg(F.min("trade_date").alias("first"), F.max("trade_date").alias("last"))
    days = trading_days(calendar)
    return bounds.join(days, (days.trade_date >= bounds["first"]) & (days.trade_date <= bounds["last"])) \
        .select("ticker", "trade_date", "idx")


def find_gaps(prices, calendar):
    """-> (ticker, date_from, date_to, n_days, filled) one row per gap, and (ticker, expected, missing) per ticker."""
    has_fill = "is_filled" in prices.columns
    real = prices.where(~F.col("is_filled")) if has_fill else prices
    expected = expected_days(prices, calendar)
    missing = expected.join(real.select("ticker", "trade_date"), ["ticker", "trade_date"], "left_anti")
    if has_fill:
        filled = prices.where("is_filled").select("ticker", "trade_date", F.lit(True).alias("filled"))
        missing = missing.join(filled, ["ticker", "trade_date"], "left")
    else:
        missing = missing.withColumn("filled", F.lit(None).cast("boolean"))
    missing = missing.withColumn("filled", F.coalesce("filled", F.lit(False)))
    # consecutive trading days share idx - row_number
    w = Window.partitionBy("ticker").orderBy("idx")
    gaps = (missing.withColumn("grp", F.col("idx") - F.row_number().over(w))
            .groupBy("ticker", "grp")
            .agg(F.min("trade_date").alias("date_from"), F.max("trade_date").alias("date_to"),
                 F.count(F.lit(1)).alias("n_days"), F.min(F.col("filled").cast("int")).cast("boolean").alias("filled"))
            .drop("grp"))
    per_ticker = (expected.groupBy("ticker").agg(F.count(F.lit(1)).alias("expected"))
                  .join(missing.groupBy("ticker").agg(F.count(F.lit(1)).alias("missing")), "ticker", "left")
                  .fillna(0, ["missing"]))
    return gaps, per_ticker
