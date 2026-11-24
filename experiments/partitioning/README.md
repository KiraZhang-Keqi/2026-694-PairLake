# Partition pruning and sort-based skipping (#50)

**Question.** Do the two layout rules of `processed/prices` (partitioned by `dt`, rows sorted by
`(ticker, trade_date)`) reduce what a query reads?

**Answer.** Each helps one kind of query:

* **Partition filter, one month:** reads **19 of 753 files** instead of 753, 0.5 MiB instead of 10.7 MiB, and takes
  57 ms instead of 476 ms (second run: 40 vs. 238 ms).
* **Sorting, one ticker in a large file:** reads **1 of 34 row groups** instead of 34, 2.7 MiB instead of 91.3 MiB, and
  takes 19 ms instead of 169 ms (second run: 20 vs. 123 ms).
* **The current layout does not help one-ticker queries.** With one small file per day, the sort order cannot skip
  anything: every file is a single row group containing every ticker, so all 753 files are read.

## Before / after

Run 1 ([results/results.csv](results/results.csv)) and run 2
([results/results_second_run.csv](results/results_second_run.csv)), median of 7 timed runs each. Files, requests and row
groups are the same in both runs, except one GET more for `unsorted` in run 2 (81).

**A. Current `processed/prices` files** (`yf_clean_survivors`: 753 files, 135,764 rows)

| Query | Filter | Files read | GET requests | Data received (MiB) | Run 1 median (min–max), ms | Run 2 median (min–max), ms |
|---|---|---:|---:|---:|---|---|
| One month (June 2024) | before: `trade_date BETWEEN …` (no `dt` filter) | 753 | 754 | 10.70 | 476 (335–563) | 238 (200–278) |
| One month (June 2024) | after: `dt BETWEEN …` | **19** | **21** | **0.52** | **57** (39–112) | **40** (34–53) |
| One ticker, full history | none possible | 753 | 754 | 10.70 | 345 (246–361) | 239 (227–293) |

**B. One ticker, full history, in one file** (4,072,920 rows, 5,640 tickers, 122,880 rows per row group)

| Layout of the copy | File (MiB) | Row groups read | GET requests | Data received (MiB) | Run 1 median (min–max), ms | Run 2 median (min–max), ms |
|---|---:|---:|---:|---:|---|---|
| before: unsorted (random) | 224.6 | 34 of 34 | 80 | 91.30 | 169 (98–229) | 123 (84–166) |
| sorted by date, then ticker | 213.7 | 34 of 34 | 77 | 89.30 | 116 (86–194) | 112 (78–154) |
| after: sorted by (ticker, trade_date) | 204.3 | **1 of 34** | **3** | **2.70** | **19** (13–43) | **20** (14–45) |

## What it means for the project

* **Filter on `dt`, not only on `trade_date`.** They hold the same date, but only `dt` is in the path. The Spark jobs
  (`adjust_prices.py`, `trading_calendar.py`) filter on `trade_date`, so this benchmark suggests trying `dt` there. That
  change is not part of this issue and was not measured in Spark.
* **Daily files suit the daily load, not per-ticker research.** Pairs work reads whole ticker histories: use the
  DuckDB warehouse (`fact_daily_price`), or a compacted copy sorted by `(ticker, trade_date)`.
* **Small files cost connections.** Each unpruned query made about 750 GET requests. Two back-to-back benchmark runs used
  up the container's network ports (about 28,000) and failed with "could not connect"; MinIO itself was healthy.

## Method

* **Engine.** DuckDB 1.5.6, 8 threads, reading Parquet from MinIO. Files read, GETs and bytes come from `EXPLAIN
  ANALYZE`.
* **Row groups read** = groups whose `ticker` min/max statistics contain the ticker (`parquet_metadata`), i.e. those a
  reader cannot skip. The received bytes agree with it.
* **Timing.** Client-side wall time with a fresh connection per run (file listing and footers included, no DuckDB cache).
  One warm-up and 7 timed runs, rotating order. All variants of a query return the same result, checked on every run.
  MinIO and the operating system may still cache file contents.
* **Part B data.** The dev variant copied 30 times with suffixed tickers (`NVDA_07`); each copy has its own factor on
  prices, returns and volume, because identical copies would compress unrealistically.

## Limits

* **Not the full universe.** Issue #50 asks for it (#37), and it is not loaded. Part A is dev data (191 tickers), part B
  is scaled dev data. Rerun when the backfill is done: the files per day stay the same, the rows per file grow.
* Laptop timings are noisy; run 1 of part A was about twice as slow as run 2. The read counts do not depend on that.

## Run

```bash
make bench-partitioning                                  # < 1 minute
make bench-partitioning ARGS="--copies 10 --runs 3"
```

Wait about a minute between two runs (network ports, see above). The script overwrites `results/` and deletes its copies
in `s3://lake/tmp/bench_partitioning/`. If `experiments/` is not mounted in the Airflow container, recreate it once
(`make up`).
