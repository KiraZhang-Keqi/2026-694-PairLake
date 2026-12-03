# Issue #36: idempotency and backfill evidence

This directory contains the reproducible count workflow for Issue #36.

## Prerequisites

Start the stack and initialize metadata/warehouse:

```bash
docker compose -f infra/docker-compose.yml up -d --build
docker compose -f infra/docker-compose.yml exec airflow-scheduler \
  python -m dq.variants
docker compose -f infra/docker-compose.yml exec airflow-scheduler \
  python warehouse/init_db.py
```

## Repeated logical-date test

Run the DAG for `2024-06-10` twice:

```bash
docker compose -f infra/docker-compose.yml exec airflow-scheduler \
  airflow dags test pairlake_daily 2024-06-10

docker compose -f infra/docker-compose.yml exec airflow-scheduler \
  python experiments/idempotency/count_rows.py \
  --date 2024-06-10 --label rerun-1 \
  --output experiments/idempotency/counts.csv

docker compose -f infra/docker-compose.yml exec airflow-scheduler \
  airflow dags test pairlake_daily 2024-06-10

docker compose -f infra/docker-compose.yml exec airflow-scheduler \
  python experiments/idempotency/count_rows.py \
  --date 2024-06-10 --label rerun-2 \
  --output experiments/idempotency/counts.csv
```

## May 2024 backfill

Historical evidence for the May 2024 individual-date runs is already recorded
in `counts.csv`. The full `2024-05-01` through `2024-05-31` command was run
before the Memorial Day holiday fix and was not rerun after that fix.

The command is reproducible for a future full rerun:

```bash
docker compose -f infra/docker-compose.yml exec airflow-scheduler \
  airflow dags backfill \
  -s 2024-05-01 -e 2024-05-31 pairlake_daily
```

Capture counts after the backfill:

```bash
docker compose -f infra/docker-compose.yml exec airflow-scheduler \
  python experiments/idempotency/count_rows.py \
  --start 2024-05-01 --end 2024-05-31 --label backfill \
  --output experiments/idempotency/counts.csv
```

To verify backfill idempotency, run the same backfill again and append a
second count snapshot with `--label backfill-rerun`, then compare the
per-date counts and duplicate columns.

## May 2024 evidence status

The individual runs for the following trading dates produced 187 raw,
186 staging, and 186 warehouse rows with zero duplicate keys:

```text
2024-05-01, 02, 03,
2024-05-06, 07, 08, 09, 10,
2024-05-13, 14, 15, 16, 17,
2024-05-20, 21, 22, 23, 24,
2024-05-28, 29, 30,
2024-05-31
```

`2024-05-31` was separately rerun and recorded as
`backfill-may31` in `counts.csv`: 187 / 186 / 186 with zero duplicates.

## Memorial Day

`2024-05-27` is an NYSE holiday. It is intentionally a zero-data date:

- no raw price partition is expected,
- no staging partition is expected,
- no warehouse delete or insert is expected,
- `validate_schema` records a passing `row_count_gt` result,
- downstream Spark clean/adjust and staging-gap tasks skip data work.

The holiday classification requires extraction evidence
`expected_zero_rows=true`, `trading_days=0`, and
`rate_limit_errors=0`. A trading day with no raw files remains blocked.

This evidence was verified with targeted holiday tests and direct
validation. A terminal full-DAG rerun was not used to create a new
May 27 warehouse evidence row.

## Count definitions

- `raw_rows`: number of yfinance raw price rows under the logical-date `dt`
  partition.
- `staging_rows`: number of `yf_raw_survivors` rows under the trade-date
  partition.
- `warehouse_rows`: number of `fact_daily_price` rows for that variant/date.
- Duplicate columns compare logical keys to row counts:
  - raw: `(ticker, trade_date)`
  - staging: `(ticker, trade_date)`
  - warehouse: `(variant_key, security_key, date_key)`

An absent object partition is counted as zero. Object-store connection,
permission, and Parquet read errors fail the count command instead of being
reported as empty data.

The appended CSV is the evidence source for rerun and backfill comparisons.

## Isolated warehouse-only rerun

On 2026-12-02, the `load_duckdb` Airflow task was run twice for
`2024-06-10` against a copy of the release snapshot. Both runs loaded
6,906 staging rows for `2024-06-03` through `2024-06-10`; the warehouse
contained 6,906 distinct keys and no duplicates after each run.
This tests the loader only, not the two complete DAG runs or the May
backfill required above.
