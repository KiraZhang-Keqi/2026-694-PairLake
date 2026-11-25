# PairLake Daily DAG v1

The `pairlake_daily` DAG implements the Issue #35 DAG v1 chain:

```text
register_variants
  -> [extract_securities, extract_corporate_actions]
  -> extract
  -> validate_schema
  -> quality_checks_raw
  -> build_trading_calendar
  -> spark_clean_adjust
  -> quality_checks_staging
  -> init_warehouse
  -> load_duckdb
  -> update_metadata
```

## Schedule

- Cron: `0 22 * * 1-5`
- Catchup: disabled
- Maximum concurrent runs: 1
- Default variant: `yf_raw_survivors`

The variant can be changed through the Airflow DAG trigger configuration:

```json
{"variant": "yf_clean_survivors"}
```

## Retry behavior

Each task has two retries with a five-minute delay and an appropriate execution
timeout. The failure callback writes a failed or blocked row only after retries
are exhausted. Exit code 2 from a DQ-blocking command is recorded as `blocked`;
other failures are recorded as `failed`.

## Run IDs

Commands receive an Airflow-style run ID:

```text
pairlake_daily.<task_id>.<YYYY-MM-DD>.<try_number>
```

The logical date is `{{ ds }}` and the selected variant is
`{{ params.variant }}`.

## Manual test

```bash
make up
docker compose -f infra/docker-compose.yml exec airflow-scheduler \
  airflow dags test pairlake_daily 2024-06-10
```

The trigger configuration must use the Airflow UI or CLI:

```bash
docker compose -f infra/docker-compose.yml exec airflow-scheduler \
  airflow dags trigger pairlake_daily \
  --conf '{"variant":"yf_raw_survivors"}'
```

This document records the v1 execution evidence. The current DAG extends that
chain with pair screening, daily signals/backtesting, curated loading, impact
tracking, and post-load curated checks; see [Daily DAG v2](daily_dag_v2.md).

## Executed verification

The following command was run against the project Docker stack on
2026-11-24:

```bash
docker compose -f infra/docker-compose.yml exec airflow-scheduler \
  airflow dags test pairlake_daily 2024-06-10
```

The default variant was `yf_raw_survivors`. Both runs ended successfully.
The first and repeated executions reached these counts:

| Stage | rows in | rows out | status |
|---|---:|---:|---|
| Securities extraction | 191 universe tickers | 4 raw snapshot rows | success |
| Corporate-action extraction | 191 tickers | 12,580 action rows | success |
| Price extraction | 191 tickers | 187 price rows | success |
| Raw schema and quality checks | 187 | 187 | success |
| Cleaning | 187 | 186 | success |
| Adjustment | 187 | 186 | success |
| Staging gap check | 186 | 186 | success |
| DuckDB load | 186 | 186 | success |

After the same logical date was rerun, DuckDB contained 186 rows for
`date_key = 20240610`, and the duplicate-key count for that date was zero.

## Issue #36 evidence boundary

The individual May 2024 trading-date runs documented in
`experiments/idempotency/counts.csv` remain valid evidence. The complete
`2024-05-01` through `2024-05-31` backfill command was attempted before the
Memorial Day holiday fix and was not rerun after that fix.

May 27 is an NYSE holiday and is intentionally excluded from raw/staging/
warehouse data. May 31 was verified separately with 187 raw, 186 staging,
and 186 warehouse rows and zero duplicate keys.
