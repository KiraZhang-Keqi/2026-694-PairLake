# Failure handling and fault injection

Issue #38 defines four failure/fault scenarios for the PairLake orchestration.

## 1. API timeout

Use the Tiingo ingestion client to point at a bad URL and shorten the timeout:

```bash
docker compose -f infra/docker-compose.yml exec -e TIINGO_API_URL=http://127.0.0.1:1 \
  -e TIINGO_TIMEOUT_SECONDS=1 airflow-scheduler \
  python -m ingestion.prices \
  --source tiingo --start 2024-06-10 --end 2024-06-10 \
  --tickers NVDA
```

The ingestion client retries the request three times, then exits with a
failed metadata status. The downstream DAG tasks do not run after extraction
fails.

## 2. Corrupt raw Parquet

Create a corrupt copy:

```bash
python -m dq.inject corrupt_parquet \
  --input /tmp/raw.parquet --output /tmp/corrupt.parquet
```

Point `validate_schema` or replace the demo raw file with this copy. The
schema stage detects unreadable/corrupt input and raises exit 2. Downstream
tasks are skipped.

## 3. Interrupted Spark task

Kill a Spark clean or adjust process during a real run, then rerun the same
logical date:

```bash
docker compose -f infra/docker-compose.yml exec airflow-scheduler \
  airflow dags test pairlake_daily 2024-06-10
```

Staging overwrites the date partition and DuckDB uses delete-then-insert.
Verify the rerun has no duplicate `(variant_key, security_key, date_key)` rows.

## 4. Silent bad data

Create copies rather than changing the original raw data:

```bash
python -m dq.inject price_x100 \
  --input /tmp/raw.parquet --output /tmp/price-x100.parquet \
  --ticker NVDA --date 2024-06-10

python -m dq.inject dropped_day \
  --input /tmp/raw.parquet --output /tmp/dropped-day.parquet \
  --ticker NVDA --date 2024-06-10

python -m dq.inject duplicate_day \
  --input /tmp/raw.parquet --output /tmp/duplicate-day.parquet \
  --ticker NVDA --date 2024-06-10

# #75: Meta's rows before the rename labelled FB, as a pre-2022 download had them
python -m dq.inject old_symbol \
  --input /tmp/raw.parquet --output /tmp/old-symbol.parquet \
  --ticker META --date 2022-06-09
```

Create a corrupt schema copy:

```bash
python -m dq.inject corrupt_schema \
  --input /tmp/raw.parquet --output /tmp/corrupt-schema.parquet
```

## Detection and action matrix

| Scenario | Detected by | Action | Data corrected? |
|---|---|---|---|
| API timeout | ingestion retries / extraction failure | fail, downstream skipped | No |
| Corrupt Parquet | `schema_matches` / Parquet reader | block, downstream skipped | No |
| Spark interrupted | rerun partition overwrite | rerun, no duplicates | Yes for staging/warehouse |
| Price ×100 | `price_jump` or out-of-range value checks | quarantine/warn by variant action | No before cleaning; quarantined if configured |
| Dropped trading day | `missing_days` / `missing_days_pct` | fix-fill or warn according to gap policy | Only when fill policy is on |
| Duplicate trading day | `unique_key` | fix latest row or quarantine according to check | Yes: duplicate removed/kept latest |
| Corrupt schema | `schema_matches` | block | No |
| Old ticker symbol (FB before META) | `ticker_change` | fix (relabel) with ticker mapping on, warn with it off | Yes when mapping is on |

The fault copies are reproducible and never edit the source raw file.

## Verified evidence

The following live and isolated checks have been executed:

- Tiingo bad URL: three inner attempts plus three outer batch attempts, exit `1`,
  latest metadata status `failed`.
- Corrupt Parquet: synthetic `issue38` partition, exit `2`, `schema_matches`
  block, quarantine copy.
- Silent price ×100: real `PriceJump.failed_pandas` caught 1 row.
- Silent duplicate day: real `UniqueKey.failed_pandas` caught 2 rows / 1 duplicate key.
- Silent dropped day: real Spark `find_gaps` found 2024-06-10.
- Interrupted/recovery simulation: isolated `2099-01-02` staging partition rerun
  produced 1 row, 1 distinct key, 0 duplicates.
- Callback unit tests verified retry and final-failure status behavior.

No normal project date or warehouse row was overwritten by these checks.

On 2026-12-02, additional checks used a separate PostgreSQL database and a
copy of the restored MinIO data:

- The real `pairlake_daily.validate_schema` Airflow task read a corrupt
  Parquet object in an otherwise unused `2025-11-20` partition. It exited
  with code `2`, copied the object to quarantine, and recorded a blocked
  run and a failed `schema_matches` check.
- A loopback-only Tiingo failure exhausted retries and recorded a failed
  ingestion run in PostgreSQL.
- On synthetic copies, `price_jump` logged two failures with action `warn`,
  while `unique_key` logged action `fix` and removed the duplicate row.
- A synthetic dropped day was detected by Spark `find_gaps`; `missing_days`
  and `missing_days_pct` were recorded with action `warn` in PostgreSQL.

These are task-level and isolated check results, not evidence that a complete
Airflow DAG ran, that downstream tasks were skipped, or that recovery after
interrupting Spark succeeded.
