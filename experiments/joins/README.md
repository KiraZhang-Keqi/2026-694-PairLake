# Broadcast vs. shuffle join (#56)

**Question.** Joining `processed/prices` (large) with `dim_security` (small): does it matter whether Spark broadcasts
the small table or shuffles both?

**Answer.** Yes: broadcast. It shuffles **0 bytes** instead of **741 MB** on 10.9M rows, and was faster in every timed
round: about **5× by median on 10.9M rows** (46.3 s → 9.0 s) and about **1.9× on the 543k staging rows** (12.7 s →
6.9 s). With Spark's default settings the join is already broadcast (`auto`), as long as the small table has size
statistics (see [below](#what-we-learned)).

| Dataset (fact × dim rows) | Strategy | Join operator | Median (s) | Min–max (s) | Shuffle write (MB) | Shuffle records | Stages | Tasks | Disk spill (MB) |
|---|---|---|---:|---|---:|---:|---:|---:|---:|
| staging (543,387 × 191) | shuffle | SortMergeJoin | 12.68 | 11.14–13.13 | 37.30 | 543,578 | 3 | 105 | 0.0 |
| staging (543,387 × 191) | broadcast | BroadcastHashJoin | 6.85 | 4.36–8.73 | 0.00 | 0 | 2 | 96 | 0.0 |
| staging (543,387 × 191) | auto | BroadcastHashJoin | 5.66 | 4.82–6.03 | 0.00 | 0 | 2 | 96 | 0.0 |
| scaled ×20 (10,867,740 × 3,820) | shuffle | SortMergeJoin | 46.32 | 28.74–63.93 | 741.06 | 10,871,560 | 3 | 22 | 251.9 |
| scaled ×20 (10,867,740 × 3,820) | broadcast | BroadcastHashJoin | 9.01 | 4.20–14.18 | 0.00 | 0 | 2 | 9 | 0.0 |
| scaled ×20 (10,867,740 × 3,820) | auto | BroadcastHashJoin | 5.39 | 4.07–6.15 | 0.00 | 0 | 2 | 9 | 0.0 |

Every run: [results/results.csv](results/results.csv), environment: [results/env.json](results/env.json).

## How far to trust the times

The shuffle numbers are exact and identical in every run. The times are not: this is a laptop with other programs
running.

* `broadcast` and `auto` execute the **same plan**, so the gap between them (9.0 s vs. 5.4 s) is measurement noise.
  Read both as "broadcast takes 4–14 s".
* An earlier run of the same benchmark (fixed strategy order, no cleanup between runs) was noisier and slower, with the
  same ordering. Its data is kept in [results/results_first_run.csv](results/results_first_run.csv):

| First run, median (min–max) in s | shuffle | broadcast | auto |
|---|---|---|---|
| staging | 15.83 (14.40–19.85) | 11.61 (11.21–14.95) | 11.93 (10.33–12.78) |
| scaled ×20 | 106.20 (55.70–142.59) | 25.87 (15.26–32.72) | 19.81 (12.23–37.88) |

* The broadcast speed-up by median is therefore 4.1× (first run) to 5.1× on the scaled data, and 1.4× to 1.9× on the
  staging data. The ordering is safe to quote, an exact factor is not.
* `local[*]` has no network: shuffle data goes to local disk only. These runs do not show what a shuffle costs on a
  cluster.

## What we learned

* **Why broadcast wins:** SortMergeJoin hashes, writes, reads and sorts every fact row (shuffle records = fact rows +
  dim rows), and spilled to disk at 10.9M rows. BroadcastHashJoin copies the 191 (3,820) dim rows once and streams the
  fact side.
* **On staging, reading hides part of the gap.** `processed/prices` is one small file per variant and day (3,012
  files, at most about 190 rows each), and all strategies pay for listing and opening them. File layout is #50.
* **`auto` needs statistics.** When `dim_security` came from driver rows (`createDataFrame` + `localCheckpoint`), Spark
  did not know its size and planned a SortMergeJoin. Read from Parquet, it broadcast. `adjust_prices.py` hints its
  small joins with `F.broadcast` explicitly, which does not depend on statistics.
* **When not to broadcast:** the small side must fit in the memory of the driver and every executor.

## Method

* **Join.** Inner join on `ticker` with the current version of `dim_security` (plus sector name) from the DuckDB
  warehouse. All strategies return exactly the fact row count, checked before timing.
* **Data.** `staging` = all four yfinance variants, dev universe, 2022–2024. `scaled` = the same rows copied 20 times
  with suffixed tickers, dimension copied the same way, 16 Parquet files; about the estimated full-universe row count
  ([dataset_sizes.md](../../docs/dataset_sizes.md)). It is not real full-universe data: rerun when #37 is loaded.
* **Strategies.** `shuffle`: `spark.sql.autoBroadcastJoinThreshold = -1`. `broadcast`: same, plus `broadcast()` hint.
  `auto`: default threshold (10 MB), no hint. The physical join operator is checked for `shuffle` and `broadcast`.
* **Timing.** One warm-up and 5 timed runs per strategy, rotating order, JVM garbage collection between runs so Spark
  deletes old shuffle files. The result goes to Spark's `noop` sink, so the only shuffle is the join's own.
* **Metrics.** Shuffle bytes, records, spill, stages and tasks come from the Spark UI's REST API (what its Stages page
  shows).

## Run

```bash
make up && make warehouse                  # dim_security in /opt/warehouse/pairlake.duckdb
make bench-joins                           # about 15 minutes
make bench-joins ARGS="--scale 5 --runs 3"
```

The script overwrites `results/` and deletes its scaled copy (`s3a://lake/tmp/bench_joins/`). If `experiments/` is not
mounted in the Airflow container, recreate it once (`make up`).
