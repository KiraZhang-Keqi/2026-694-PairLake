# Issue #38 failure-handling evidence

All fault inputs were isolated in `/tmp`, `2099-*` synthetic data, or dedicated
synthetic MinIO partitions. Normal project dates and Parquet partitions were
not overwritten.

## API timeout

Command:

```bash
docker compose -f infra/docker-compose.yml exec airflow-scheduler \
  env TIINGO_API_URL='http://127.0.0.1:1/{ticker}/prices' \
      TIINGO_TIMEOUT_SECONDS=0.1 TIINGO_API_KEY=test-token \
  python -m ingestion.prices --source tiingo \
  --start 2024-06-10 --end 2024-06-10 --tickers NVDA \
  --batch-size 1 --sleep 0
```

Observed:

- Tiingo request failed on three inner attempts.
- Outer batch retry also ran three times.
- Command exited `1`.
- PostgreSQL latest run:
  `manual.prices_tiingo.2026-11-25.2`
- Status: `failed`
- Error: `ingestion API/batch failure`

## Corrupt Parquet

An isolated file was written to:

```text
lake/raw/prices/source=issue38/dt=2099-01-02/part-corrupt.parquet
```

Validation command:

```bash
docker compose -f infra/docker-compose.yml exec airflow-scheduler \
  python -m dq.raw_checks --stage schema \
  --source issue38 --dt 2099-01-02
```

Observed:

- PyArrow reported invalid/missing Parquet footer bytes.
- `schema_matches` logged `block`.
- The command exited `2`.
- The file was copied to the synthetic quarantine path.
- The synthetic dataset and quarantine/raw file were cleaned up.

## Silent faults

Isolated Python/Spark checks observed:

| Fault | Check | Result |
|---|---|---|
| Price ×100 | `price_jump` | 1 failed row |
| Duplicate day | `unique_key` | 2 failed rows / 1 duplicate key |
| Dropped trading day | `missing_days` via Spark `find_gaps` | Gap 2024-06-10, 1 day |

The DQ result matrix is:

- price ×100: quarantine/warn according to variant action
- dropped day: fill or warn according to gap policy
- duplicate day: fix or quarantine according to unique-key action

## Interrupted-Spark recovery

An isolated synthetic raw row was written for trade date `2099-01-02`.
`clean_prices.py` was run twice for `yf_raw_survivors`:

- First run: `1` row in, `1` row out
- Second run: `1` row in, `1` row out
- Staging count: `1`
- Distinct `(ticker, trade_date)` count: `1`
- Duplicate key count: `0`

This verifies rerun recovery and partition idempotency. It is not evidence
of a live SIGTERM/SIGKILL mid-write; no normal data was used for an
interruption kill test.

## Failure callback

The callback unit test verified:

- retry 2 of max 2: no final metadata write
- retry 3 after max 2: final metadata write
- exit code 2 maps to `blocked`
- other exceptions map to `failed`
