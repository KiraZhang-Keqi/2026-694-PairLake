# Broadcast vs. shuffle join (#56)

**Question.** Joining `processed/prices` (large) with `dim_security` (small): does it matter whether Spark broadcasts
the small table or shuffles both?

**Answer.** Yes: broadcast. It shuffles **0 bytes** instead of **774 MB** on 11.7M rows, and was faster by median: about
**4.2×** on 11.7M rows (48.9 s → 11.7 s) and about **1.7×** on the 5.9M staging rows (36.4 s → 21.9 s). With Spark's default
settings the join is already broadcast (`auto`), as long as the small table has size statistics (see [below](#what-we-learned)).

| Dataset (fact × dim rows) | Strategy | Join operator | Median (s) | Min–max (s) | Shuffle write (MB) | Shuffle records | Stages | Tasks | Disk spill (MB) |
|---|---|---|---:|---|---:|---:|---:|---:|---:|
| staging (5,855,152 × 1,200) | shuffle | SortMergeJoin | 36.44 | 34.18–37.50 | 346.87 | 5,856,352 | 3 | 215 | 0.0 |
| staging (5,855,152 × 1,200) | broadcast | BroadcastHashJoin | 21.87 | 16.45–23.70 | 0.00 | 0 | 2 | 206 | 0.0 |
| staging (5,855,152 × 1,200) | auto | BroadcastHashJoin | 17.03 | 9.11–21.89 | 0.00 | 0 | 2 | 206 | 0.0 |
| scaled ×2 (11,710,304 × 2,400) | shuffle | SortMergeJoin | 48.90 | 39.86–50.56 | 774.36 | 11,712,704 | 3 | 22 | 386.3 |
| scaled ×2 (11,710,304 × 2,400) | broadcast | BroadcastHashJoin | 11.73 | 6.82–15.12 | 0.00 | 0 | 2 | 9 | 0.0 |
| scaled ×2 (11,710,304 × 2,400) | auto | BroadcastHashJoin | 9.91 | 6.73–14.19 | 0.00 | 0 | 2 | 9 | 0.0 |

Every run: [results/results.csv](results/results.csv), environment: [results/env.json](results/env.json).

## How far to trust the times

The shuffle numbers are exact and identical in every run. The times are not: this is a laptop with other programs
running.

* `broadcast` and `auto` execute the **same plan**, so the gap between them is measurement noise. Read both as
  "broadcast takes 7–24 s".
* Earlier runs on the dev universe (543k staging rows, and a ×20 copy of 10.9M rows) showed the same ordering: broadcast
  1.4–1.9× faster on staging and 4.1–5.1× on the scaled copy, shuffling 0 bytes instead of 741 MB. Kept in
  [results/dev_universe/](results/dev_universe/).
* The ordering is safe to quote, an exact factor is not.
* `local[*]` has no network: shuffle data goes to local disk only. These runs do not show what a shuffle costs on a
  cluster.

## What we learned

* **Why broadcast wins:** SortMergeJoin hashes, writes, reads and sorts every fact row (shuffle records = fact rows +
  dim rows), and spilled 386 MB to disk at 11.7M rows. BroadcastHashJoin copies the 1,200 (2,400) dim rows once and streams the
  fact side.
* **On staging, reading hides part of the gap.** `processed/prices` is one small file per variant and day (6,538
  files), and all strategies pay for listing and opening them. File layout is #50.
* **`auto` needs statistics.** When `dim_security` came from driver rows (`createDataFrame` + `localCheckpoint`), Spark
  did not know its size and planned a SortMergeJoin. Read from Parquet, it broadcast. `adjust_prices.py` hints its
  small joins with `F.broadcast` explicitly, which does not depend on statistics.
* **When not to broadcast:** the small side must fit in the memory of the driver and every executor.

## Method

* **Join.** Inner join on `ticker` with the current version of `dim_security` (plus sector name) from the DuckDB
  warehouse. All strategies return exactly the fact row count, checked before timing.
* **Data.** `staging` = all six variants as staged on 2026-11-25: the four yfinance variants with the milestone universe
  (1,200 tickers, 2020–2024) and the two Tiingo variants (dev universe, 2022–2024). `scaled` = the same rows copied twice
  with suffixed tickers, dimension copied the same way, 16 Parquet files. It is not the full universe (#37).
* **Strategies.** `shuffle`: `spark.sql.autoBroadcastJoinThreshold = -1`. `broadcast`: same, plus `broadcast()` hint.
  `auto`: default threshold (10 MB), no hint. The physical join operator is checked for `shuffle` and `broadcast`.
* **Timing.** One warm-up and 5 timed runs per strategy, rotating order, JVM garbage collection between runs so Spark
  deletes old shuffle files. The result goes to Spark's `noop` sink, so the only shuffle is the join's own.
* **Metrics.** Shuffle bytes, records, spill, stages and tasks come from the Spark UI's REST API (what its Stages page
  shows).

## Run

```bash
make up && make warehouse                  # dim_security in /opt/warehouse/pairlake.duckdb
make bench-joins ARGS="--scale 2"         # about 15 minutes
make bench-joins ARGS="--scale 5 --runs 3"
```

`make warehouse` loads the dev universe; for the milestone data run `python warehouse/init_db.py --tickers-file
config/universe_milestone.csv` (#117) first, or the row-count check fails. These results were produced by running
`bench.py` in a separate container; the `make` target itself was not run. The script overwrites `results/` and deletes its scaled copy (`s3a://lake/tmp/bench_joins/`). If `experiments/` is not
mounted in the Airflow container, recreate it once (`make up`).
