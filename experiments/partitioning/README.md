# Partition pruning and sort-based skipping (#50)

**Question.** Do the two layout rules of `processed/prices` (partitioned by `dt`, rows sorted by
`(ticker, trade_date)`) reduce what a query reads?

**Answer.** Each helps one kind of query (milestone universe, 2020–2024, 1,395,557 rows):

* **Partition filter, one month:** reads **19 of 1,258 files** instead of 1,258, 0.9 MiB instead of 20.2 MiB, and takes
  207 ms instead of 632 ms (second run: 134 vs. 650 ms).
* **Sorting, one ticker in a large file:** reads **1 of 35 row groups** instead of 35, 2.6 MiB instead of 60.1 MiB, and
  takes 13 ms instead of 99 ms (second run: 20 vs. 105 ms).
* **The current layout does not help one-ticker queries.** With one small file per day, the sort order cannot skip
  anything: all 1,258 files are read.

## Before / after

Run 1 ([results/results.csv](results/results.csv)) and run 2
([results/results_second_run.csv](results/results_second_run.csv)), median of 7 timed runs each. Files, requests, bytes and row
groups are the same in both runs.

**A. Current `processed/prices` files** (`yf_clean_survivors`: 1,258 files, 1,395,557 rows)

| Query | Filter | Files read | GET requests | Data received (MiB) | Run 1 median (min–max), ms | Run 2 median (min–max), ms |
|---|---|---:|---:|---:|---|---|
| One month (June 2024) | before: `trade_date BETWEEN …` (no `dt` filter) | 1,258 | 1,298 | 20.20 | 632 (560–716) | 650 (553–696) |
| One month (June 2024) | after: `dt BETWEEN …` | **19** | **41** | **0.89** | **207** (79–243) | **134** (64–273) |
| One ticker, full history | none possible | 1,258 | 3,776 | 38.60 | 1,144 (975–1,292) | 1,152 (1,082–1,381) |

**B. One ticker, full history, in one file** (4,186,671 rows, 3,477 tickers, 122,880 rows per row group)

| Layout of the copy | File (MiB) | Row groups read | GET requests | Data received (MiB) | Run 1 median (min–max), ms | Run 2 median (min–max), ms |
|---|---:|---:|---:|---:|---|---|
| before: unsorted (random) | 234.0 | 35 of 35 | 89 | 60.10 | 99 (56–146) | 105 (72–133) |
| sorted by date, then ticker | 219.5 | 35 of 35 | 79 | 88.40 | 91 (86–346) | 121 (74–196) |
| after: sorted by (ticker, trade_date) | 211.2 | **1 of 35** | **3** | **2.60** | **13** (11–32) | **20** (12–46) |

An earlier run on the dev universe (191 tickers, 753 files) gave the same read pattern (19 of 753 files, 1 of 34 row groups):
[results/dev_universe/](results/dev_universe/).

## What it means for the project

* **Filter on `dt`, not only on `trade_date`.** They hold the same date, but only `dt` is in the path. The Spark jobs
  (`adjust_prices.py`, `trading_calendar.py`) filter on `trade_date`, so this benchmark suggests trying `dt` there. That
  change is not part of this issue and was not measured in Spark.
* **Daily files suit the daily load, not per-ticker research.** Pairs work reads whole ticker histories: use the
  DuckDB warehouse (`fact_daily_price`), or a compacted copy sorted by `(ticker, trade_date)`.
* **Small files cost connections.** An unpruned query makes 1,300 (one month) to 3,800 (one ticker) GET requests. Without pauses the benchmark used up
  the container's network ports (about 28,000) and failed with "could not connect"; MinIO itself was healthy. `--pause`
  (default 5 s, not timed) avoids it.

## Method

* **Engine.** DuckDB 1.5.6, 8 threads, reading Parquet from MinIO. Files read, GETs and bytes come from `EXPLAIN
  ANALYZE`.
* **Row groups read** = groups whose `ticker` min/max statistics contain the ticker (`parquet_metadata`), i.e. those a
  reader cannot skip. The received bytes agree with it.
* **Timing.** Client-side wall time with a fresh connection per run (file listing and footers included, no DuckDB cache).
  One warm-up and 7 timed runs, rotating order. All variants of a query return the same result, checked on every run.
  MinIO and the operating system may still cache file contents.
* **Part B data.** The variant copied 3 times with suffixed tickers (`NVDA_00`); each copy has its own factor on
  prices, returns and volume, because identical copies would compress unrealistically.

## Limits

* **Milestone universe (1,200 tickers), not the full universe** issue #50 asks for (#37). Part B is scaled data.
* Laptop timings are noisy; the read counts do not depend on that. Dev and milestone times are not comparable: the number of files differs too.

## Run

```bash
make bench-partitioning ARGS="--copies 3"                # about 3 minutes
make bench-partitioning ARGS="--copies 10 --runs 3"
```

Wait about two minutes between two runs (network ports, see above). These results were produced by running `bench.py` in a separate container; the `make` target itself was not run. The script overwrites `results/` and deletes its copies
in `s3://lake/tmp/bench_partitioning/`. If `experiments/` is not mounted in the Airflow container, recreate it once
(`make up`).
