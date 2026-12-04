# PostgreSQL indexes benchmark (#51)

## Corrected benchmark results

The corrected benchmark was run on 2026-12-03 with the fixed query definitions
against synthetic data: 521,000 rows (500 securities × 521 trading days × 2 variants).
All three queries now use the proper warehouse schema and correct date logic.

| Corrected query | Baseline ms | Indexed ms | Speedup |
|---|---:|---:|---:|
| Q1: Point lookup by ticker and trade date | 0.90 | 0.89 | 1.01× |
| Q2: Date-range aggregation (30 days) | 29.32 | 4.53 | 6.47× |
| Q3: Date-range join to dim_security (60 days) | 33.79 | 18.06 | 1.87× |

Medians of 3 client-side timed runs after warm-up. The baseline retains the
primary-key index; the second phase adds B-tree indexes on `(security_key, date_key)`
and `(date_key)`. Query plans with EXPLAIN ANALYZE, timings, and environment data
are in [`corrected_run_full/`](results/corrected_run_full/).

### Historical benchmark (2026-11-25, incorrect queries)

**DEPRECATED**: The [`results/`](results/) subdirectory contains a historical
synthetic-data run before the query corrections. That run used **incorrect queries**
(Q1 was a security-key range, Q3 used an invalid date key). The old timings and
plans do not apply to the corrected benchmark and should not be referenced:

| Old query | Baseline ms | Indexed ms | Speedup | Issue |
|---|---:|---:|---:|---|
| Security-key range (Q1 old) | 84.46 | 5.92 | 14.27× | Incorrect: should be ticker + date point lookup |
| Date aggregation (Q2) | 68.78 | 20.78 | 3.31× | Valid logic, but different dataset |
| Join with invalid key (Q3 old) | 104.88 | 4.39 | 23.89× | Incorrect: used `20220153` (invalid date) |

See the original [environment](results/env.json) and [historical summary](results/summary.md)
for context. The indexed Q1 plan used a bitmap heap scan; Q3 used a nested-loop
join without the as-of-date filter.

## Warehouse mapping and corrected queries

The actual [warehouse DDL](../../warehouse/ddl.sql) defines `fact_daily_price`
with `security_key` and `date_key`; `ticker` lives in `dim_security` and the
calendar date lives in `dim_date.date`. The logical ticker + trade-date point
lookup joins both dimensions and checks that the date falls within the
security version's inclusive `valid_from`–`valid_to` interval, following the
[warehouse contract](../../docs/contracts/warehouse.md). The PostgreSQL
benchmark copy includes the required columns of `dim_security` and `dim_date`,
the `dim_sector` dimension, and the selected variant's price facts. Sector
names are joined through `sector_key`, as in the warehouse.

The benchmark adds B-tree indexes on `(security_key, date_key)` and
`(date_key)` to a PostgreSQL copy. It does **not** create an index on the
literal columns `(ticker, trade_date)`: those columns are not both present on
the fact table. The baseline retains the fact primary-key index on
`(variant_key, security_key, date_key)` and the dimension primary keys.

The three corrected queries are a ticker/date point lookup, a 30-calendar-day
date range aggregation, and a 60-calendar-day range joined to security.
Range endpoints are existing dates from `dim_date` that have fact rows for
the selected variant, not integers added to YYYYMMDD keys. All three queries
filter to that same variant. Both phases run the same queries. Each phase
captures `EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)`, warms up and reports the
median of the requested number of client-side timings. Tables are analyzed
before the baseline and the fact table is analyzed after index creation.

## Reproduction

The corrected benchmark has been run with synthetic data (see results above).

**To reproduce the corrected benchmark** using synthetic data with the same
parameters, configure this checkout's Compose environment as described in
[environment setup](../../docs/setup.md) and ensure the scheduler is running.
In particular, when using multiple Git worktrees, `docker compose exec`
reuses the running container; it does not change its bind mounts. Check them
before running either the benchmark or tests:

```bash
docker inspect --format '{{range .Mounts}}{{println .Source " -> " .Destination}}{{end}}' \
  "$(docker compose -f infra/docker-compose.yml ps -q airflow-scheduler)"
```

Confirm that the source for `/opt/airflow/experiments` is this checkout's
`experiments/` directory and that `/opt/warehouse` contains the intended
warehouse. Otherwise the command can execute another checkout's code and
write its results there. Configure an appropriate stack before proceeding;
do not recreate an existing shared stack without checking its effects.

With the correct stack running, to run a new synthetic benchmark:

```bash
docker compose -f infra/docker-compose.yml exec -T airflow-scheduler \
  python experiments/indexes/bench.py --source synthetic --securities 500 --years 2 --variants 2 --runs 3
```

Or to benchmark against warehouse data:

```bash
docker compose -f infra/docker-compose.yml exec -T airflow-scheduler \
  python experiments/indexes/bench.py --source warehouse --variant yf_raw_survivors
```

`--variant` is a warehouse `variant_id`, not a numeric key. When exactly one
variant has fact rows it may be omitted; if several do, it is required. An
unknown or empty variant fails before a PostgreSQL schema is created. The
run reads `$WAREHOUSE_DB` if set, otherwise
`$WAREHOUSE_DIR/pairlake.duckdb` (default `/opt/warehouse/pairlake.duckdb`).
It checks the selected facts' date, sector and as-of security references and
copies all their rows from a read-only DuckDB snapshot, in batches. The
snapshot is closed after copying. No warehouse data are changed.

Defaults are 2,000 securities, 10 years, 2 variants, 3 timed runs and seed
0.42. `--output PATH` selects a new results directory; it must not already
exist. Otherwise a unique directory is created under `results/`. Existing
historical results are not overwritten.

Each run creates a uniquely named `index_bench_<id>` PostgreSQL schema. The
script does not drop it or any existing schema, including `bench`; it prints
the created schema name for inspection. It writes the timing table, plans,
environment and generated summary to the new output directory. Ensure
adequate disk space before running.

The warehouse mode uses an isolated PostgreSQL copy, not PostgreSQL warehouse
tables in place. The corrected queries and copy have been checked using
controlled PostgreSQL fixtures, but the full benchmark on warehouse data
remains unverified. A run's `env.json` records its variant ID and key, selected
row count, date window, source path, and PostgreSQL fact heap/index/total
bytes after adding indexes. Its CPU count is from the benchmark client and may
not reflect its container quota or PostgreSQL's available CPUs. The historical
synthetic results remain unchanged.

The focused tests use in-memory fixtures, mocked benchmark operations and
temporary output directories. With PostgreSQL available, the optional tests
run SELECTs over CTE fixtures and copy fixture data into connection-local
temporary tables, which PostgreSQL removes when the connection closes. They
do not run the benchmark or modify persistent database objects:

```bash
docker compose -f infra/docker-compose.yml exec -T -e INDEXES_TEST_POSTGRES=1 airflow-scheduler \
  python -B -m unittest discover -s experiments/indexes -p test_indexes_benchmark.py -v
```

The original measured environment and the distinction between configured,
measured and unknown resources are documented in
[experiment configuration](../../docs/experiment_config.md).
