"""Issue #57: Spark vs DuckDB 60-observation rolling z-score."""
import csv
import math
import time
from datetime import date, timedelta
from pathlib import Path

import duckdb
from pyspark.sql import SparkSession, Window, functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DateType, DoubleType
)

OUT = Path(__file__).resolve().parent
LOOKBACK = 60
N_PAIRS = 16
N_DATES = 500

# Generate one deterministic input, shared unchanged by both engines.
start = date(2024, 1, 1)
rows = []
for pair in range(N_PAIRS):
    for day in range(N_DATES):
        spread = (
            0.4 * math.sin(day / 13.0 + pair)
            + 0.2 * math.cos(day / 31.0)
            + 0.0002 * day
        )
        rows.append((
            "benchmark_variant",
            f"PAIR_{pair:03d}",
            "lb60_in2.0_out0.5",
            start + timedelta(days=day),
            float(spread),
        ))

schema = StructType([
    StructField("variant_id", StringType(), False),
    StructField("pair_id", StringType(), False),
    StructField("param_set_id", StringType(), False),
    StructField("trade_date", DateType(), False),
    StructField("spread", DoubleType(), False),
])

keys = ["variant_id", "pair_id", "param_set_id", "trade_date"]

spark = (
    SparkSession.builder
    .master("local[2]")
    .appName("PairLake-window-benchmark-57")
    .config("spark.ui.enabled", "false")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

try:
    spark_input = spark.createDataFrame(rows, schema)
    window = (
        Window.partitionBy("variant_id", "pair_id", "param_set_id")
        .orderBy("trade_date")
        .rowsBetween(1 - LOOKBACK, 0)
    )

    start_spark = time.perf_counter()
    spark_result = (
        spark_input
        .withColumn("n", F.count("spread").over(window))
        .withColumn(
            "spread_mean",
            F.when(F.col("n") == LOOKBACK, F.avg("spread").over(window))
        )
        .withColumn(
            "spread_std",
            F.when(
                F.col("n") == LOOKBACK,
                F.stddev_samp("spread").over(window)
            )
        )
        .withColumn(
            "zscore",
            F.when(
                F.col("spread_std") > 0,
                (F.col("spread") - F.col("spread_mean")) /
                F.col("spread_std")
            )
        )
        .select(*keys, "spread_mean", "spread_std", "zscore")
        .collect()
    )
    spark_seconds = time.perf_counter() - start_spark

    con = duckdb.connect(":memory:")
    con.execute("""
        CREATE TABLE input (
            variant_id VARCHAR,
            pair_id VARCHAR,
            param_set_id VARCHAR,
            trade_date DATE,
            spread DOUBLE
        )
    """)
    con.executemany("INSERT INTO input VALUES (?, ?, ?, ?, ?)", rows)

    sql = """
    WITH rolling AS (
        SELECT
            variant_id,
            pair_id,
            param_set_id,
            trade_date,
            spread,
            COUNT(spread) OVER w AS n,
            AVG(spread) OVER w AS avg60,
            STDDEV_SAMP(spread) OVER w AS std60
        FROM input
        WINDOW w AS (
            PARTITION BY variant_id, pair_id, param_set_id
            ORDER BY trade_date
            ROWS BETWEEN 59 PRECEDING AND CURRENT ROW
        )
    )
    SELECT variant_id, pair_id, param_set_id, trade_date,
           CASE WHEN n = 60 THEN avg60 END AS spread_mean,
           CASE WHEN n = 60 THEN std60 END AS spread_std,
           CASE WHEN n = 60 AND std60 > 0
                THEN (spread - avg60) / std60 END AS zscore
    FROM rolling
    """
    start_duckdb = time.perf_counter()
    duck_result = con.execute(sql).fetchall()
    duck_seconds = time.perf_counter() - start_duckdb
    con.close()

    spark_values = {tuple(r[:4]): tuple(r[4:]) for r in spark_result}
    duck_values = {tuple(r[:4]): tuple(r[4:]) for r in duck_result}

    assert spark_values.keys() == duck_values.keys(), "Row keys differ"

    max_diffs = [0.0, 0.0, 0.0]
    matched = 0

    for key in spark_values:
        a, b = spark_values[key], duck_values[key]
        for i in range(3):
            if a[i] is None or b[i] is None:
                assert a[i] is None and b[i] is None, (
                    f"Null mismatch: {key}, metric {i}"
                )
            else:
                assert math.isfinite(a[i]) and math.isfinite(b[i])
                max_diffs[i] = max(max_diffs[i], abs(a[i] - b[i]))
        matched += 1

    maximum = max(max_diffs)
    passed = maximum <= 1e-9

    with (OUT / "timings.csv").open("w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow([
            "engine", "input_rows", "output_rows", "window",
            "seconds", "max_abs_diff", "tolerance", "passed"
        ])
        for engine, seconds in [
            ("Spark", spark_seconds),
            ("DuckDB", duck_seconds),
        ]:
            writer.writerow([
                engine, len(rows), matched, LOOKBACK,
                f"{seconds:.6f}", f"{maximum:.12g}", "1e-9", passed
            ])

    with (OUT / "synthetic_summary.md").open("w") as f:
        f.write(f"""# Rolling window benchmark — issue #57

The same deterministic synthetic spread dataset ({len(rows):,} rows,
{N_PAIRS} pairs, {N_DATES} observations per pair) was evaluated using
Spark and DuckDB.

Both implementations use a 60-observation trailing window including
the current row, with sample standard deviation (`stddev_samp`).
Statistics are null until all 60 observations are present; z-score
is null if the rolling standard deviation is zero.

| Metric | Result |
|---|---:|
| Spark seconds | {spark_seconds:.6f} |
| DuckDB seconds | {duck_seconds:.6f} |
| Maximum absolute mean difference | {max_diffs[0]:.12g} |
| Maximum absolute std difference | {max_diffs[1]:.12g} |
| Maximum absolute z-score difference | {max_diffs[2]:.12g} |
| Required tolerance | 1e-9 |
| Pass | {passed} |

Run with `python experiments/window_functions/bench_synthetic.py`.

Timings are one local execution per engine, including result
materialization but excluding Spark session startup and initial input
creation. They are illustrative, not statistically robust performance
measurements. The input is synthetic, not restored market data.
""")

    print(f"Input rows: {len(rows)}")
    print(f"Matched outputs: {matched}")
    print(f"Spark seconds: {spark_seconds:.6f}")
    print(f"DuckDB seconds: {duck_seconds:.6f}")
    print(f"Maximum mean difference: {max_diffs[0]:.12g}")
    print(f"Maximum std difference: {max_diffs[1]:.12g}")
    print(f"Maximum z-score difference: {max_diffs[2]:.12g}")
    print(f"Tolerance: 1e-9")
    print(f"PASS: {passed}")

    if not passed:
        raise AssertionError("Numerical tolerance not met")

finally:
    spark.stop()
