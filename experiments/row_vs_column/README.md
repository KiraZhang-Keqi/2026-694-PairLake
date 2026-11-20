# Row store vs. column store (#49)

**Question.** Should the analytical warehouse (`fact_daily_price` and everything the pairs research reads) live in
PostgreSQL, which the platform already runs for metadata, or in a column store (DuckDB)?

**Answer.** DuckDB. On a 10.4M-row price table it runs the research-style queries **38–66× faster** and needs
**about a third of the disk**. PostgreSQL keeps its edge only where row stores are built to win: fetching one
security's rows by primary key, and there the two are within a millisecond of each other. So the split stays as it is:
PostgreSQL for metadata and run logs (small, transactional, row-at-a-time), DuckDB for the warehouse.

![Median query time](results/chart.svg)

| Query | What it stands for | PostgreSQL (ms) | DuckDB (ms) | Speed-up |
|---|---|---:|---:|---:|
| Q1 Monthly avg close by sector | sector dashboards, star-join + group-by | 543.9 | 9.5 | 57.1× |
| Q2 Rolling 20-day average | signal features (window over every security) | 3,993.8 | 81.2 | 49.2× |
| Q3 Top 20 daily movers in a year | outlier / DQ screening, sort over a year | 270.2 | 4.8 | 56.6× |
| Q4 Annualized volatility per stock-year | risk stats, group-by over the full table | 458.6 | 12.2 | 37.7× |
| Q5 Pair return correlation, one sector-year | the pairs correlation gate (self-join) | 871.4 | 13.2 | 66.2× |
| C1 One stock's full history (control) | point lookup on the primary key | 1.0 | 0.6 | 1.5× |

| On disk | PostgreSQL | DuckDB |
|---|---:|---:|
| `fact_daily_price` heap | 1,254 MB | |
| primary-key index | 314 MB | |
| **total incl. dimensions** | **1,569 MB** | **485 MB** |

Loading: DuckDB builds the table in 1.7 s; PostgreSQL needs 68 s for COPY + primary key + VACUUM ANALYZE.
Full numbers: [results/summary.md](results/summary.md), every run: [results/results.csv](results/results.csv),
environment: [results/env.json](results/env.json).

## Why the gap

The analytical queries read 2–4 of the table's 14 columns but every row. A row store reads whole rows (all 14 columns,
about 126 bytes per row on disk including the tuple header) one page at a time; a column store reads only the columns used,
compressed, in vectors, on all cores. The point lookup is the reverse case: ~2,500 rows found through the B-tree,
which is what PostgreSQL's layout is for.

## Method

* **Data.** 10,436,000 rows: 2,000 securities × 10 years of trading days × 2 data variants, same columns and primary
  key as `fact_daily_price` in `warehouse/ddl.sql`, plus a security and a date dimension. Prices are seeded random
  walks generated in DuckDB, so a rerun gives the same table. The real table replaces them with `--source warehouse`
  once the full-universe backfill (#37) is loaded; the queries do not change.
* **Same data, same SQL.** The table is built once in DuckDB and streamed into PostgreSQL with `COPY`. Both engines run
  the identical SQL text.
* **Timing.** One warm-up run, then 5 timed runs per query and engine; the median is reported. Client-side wall
  time including fetching the result. Queries that would return millions of rows (Q2, Q5) aggregate them, so the
  timing measures the engine, not the network.
* **Environment.** Both engines in the same Docker VM: DuckDB 2.0.0 in-process in the Airflow container (14 threads),
  PostgreSQL 16.15 in its own container with the stock settings (`shared_buffers` 128MB, `work_mem` 4MB, 2 parallel
  workers per gather). No tuning on either side: this compares storage layouts, not tuned servers. Index and
  `EXPLAIN ANALYZE` experiments are #51.
* **Caveats.** Default PostgreSQL settings are conservative; a tuned server (more memory, more parallel workers)
  narrows the gap but does not change the column-vs-row reading argument above. Synthetic data compresses a little
  differently from real prices; rerun on the real table before quoting exact ratios.

## Run

```bash
make up                                          # stack running
make bench-row-col                               # default scale, ~2 minutes
make bench-row-col ARGS="--securities 500 --years 5 --runs 3"
make bench-row-col ARGS="--source warehouse"     # the real fact_daily_price (#37)
make bench-row-col ARGS="--keep"                 # keep the bench schema / DuckDB file for inspection
```

The script writes `results/` and then drops its `bench` schema in PostgreSQL and the
`/opt/warehouse/bench_row_vs_column.duckdb` file. After pulling this branch, recreate the Airflow containers once
(`make up`) so `experiments/` is mounted.
