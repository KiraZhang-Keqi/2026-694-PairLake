# dq/ — data-quality framework (#24, #25)

| File | What |
|---|---|
| `meta_log.py` | write runs, checks and impact rows to PostgreSQL `meta.*` (#24) |
| `checks.py` | `Check` interface + built-ins; pandas **and** Spark DataFrames (and Arrow tables for `schema_matches`) |
| `runner.py` | `apply_checks()`: runs checks in order, applies each check's action, logs every result |
| `raw_checks.py` | raw-layer checks on one ingestion of `raw/prices` (DAG tasks `validate_schema`, `quality_checks_raw`) |
| `selftest.py` | proves pandas == Spark and writes one quarantine example to MinIO |
| `variants.py` | `config/variants.yml` → `meta.data_variants` (#67) |
| `source_check.py` | cross-source check `source_disagreement`: Tiingo vs. yfinance per ticker-day (#73) |

## Concepts

* **Check** = `name, severity, action` + `run(df) -> CheckResult(passed, rows_checked, rows_failed, failed_rows, detail)`.
  A check only finds rows; it never writes.
* **Severity**: `critical` / `major` / `minor`. **Action** (what is done when it fails):

  | Action | Effect | Job result |
  |---|---|---|
  | `block` | log, raise `DQBlocked` | run `blocked`, exit code **2**, downstream must not run |
  | `quarantine` | failed rows → quarantine path with `dq_check, dq_reason, dq_severity, dq_result_id, quarantined_at`, removed from the output | continues |
  | `fix` | `check.fix(df)` (e.g. `unique_key` keeps the latest `ingested_at`) | continues |
  | `warn` | log only | continues |

* **Logging**: a passing check → one `meta.dq_check_results` row (`passed = true`, ticker null). A failing row-level
  check → **one row per ticker** with the failed date range (`date_from`, `date_to`); each is an *issue* #69 links to
  pairs. Quarantined rows carry that row's `result_id` as `dq_result_id`. `action` holds what was actually done.
* **Quarantine paths** (contracts): raw `s3://lake/quarantine/raw/<dataset>/source=<src>/dt=<ingestion date>/<check>/`
  (`runner.raw_quarantine`), staging `s3://lake/quarantine/staging/variant_id=<id>/check=<check>/dt=<trade_date>/`
  (`runner.staging_quarantine`).
* **Variants**: a variant with `dq_exclusions: false` downgrades its **soft** checks to `warn`; hard checks keep their
  action (docs/contracts/staging.md).
* **Isolated experiments**: `PAIRLAKE_LAKE_ROOT` redirects staging and quarantine paths, and
  `PAIRLAKE_VARIANTS_CONFIG` selects a variant registry. `clean_prices` and `adjust_prices` accept
  `--disable-dq` only under `s3a://lake/tmp/`; this bypasses their checks and must not be used for production.
  The adjustment job additionally requires survivors, no gap filling, and no DQ exclusions.

## Built-in checks

| Class | Name | Fails when |
|---|---|---|
| `NotNull(columns)` | `not_null` | any listed column is null / NaN |
| `UniqueKey(key, order_by=)` | `unique_key` | a key occurs more than once (all its rows fail); `fix` keeps the max `order_by` |
| `RowCountGt(n)` | `row_count_gt` | rows ≤ n (table level) |
| `ValueBetween(columns, low, high, *_inclusive, null_fails)` | `value_between` | outside the bounds |
| `PositivePrice(columns)` | `positive_price` | price ≤ 0 or null |
| `SchemaMatches({col: type}, allow_extra=)` | `schema_matches` | missing / extra column or wrong type (table level) |
| `PriceJump(threshold, ret_col, exempt_col)` | `price_jump` | `|ret_1d| > threshold` and not exempt (e.g. split that day) |
| `Expression(name, pandas_mask=, spark_condition=)` | any | your own predicate returns true |

## Adding a check for your layer

```python
from dq.checks import Expression, NotNull, UniqueKey
from dq.runner import DQBlocked, apply_checks, staging_quarantine
from dq import meta_log

run_id = meta_log.log_run_start("my_task", variant_id=variant, logical_date=ds, run_id=args.run_id)
checks = [
    UniqueKey(["variant_id", "pair_id", "formation_end"], severity="critical", action="block"),
    Expression("pair_order", spark_condition=lambda: F.col("ticker_a") >= F.col("ticker_b"),
               severity="critical", action="block"),
]
try:
    df, summary = apply_checks(df, checks, run_id=run_id, dataset_id="curated.pair_funnel", variant_id=variant,
                               quarantine=staging_quarantine(variant))   # or your layer's path
except DQBlocked as e:
    meta_log.log_run_end(run_id, status="blocked", error=str(e))
    sys.exit(2)
```

1. Pick severity + action from your contract's "Checks at this layer" table; add the row there if it is new.
2. `dataset_id` must exist in `meta.dataset_registry` (`dq/meta_log.py` `DATASETS`; `make meta` re-registers).
3. Row-level checks need `ticker` and `trade_date` columns for per-ticker issue rows; pass
   `ticker_col` / `date_col` / `key_cols` to `apply_checks` otherwise.
4. Exit with code 2 on `DQBlocked` so Airflow fails the task (Tanvi's DAG routes on it).

## Run

```bash
make meta                                                             # schema + datasets
docker compose -f infra/docker-compose.yml exec -T airflow-scheduler python -m dq.selftest
docker compose -f infra/docker-compose.yml exec -T airflow-scheduler python -m dq.raw_checks --stage schema --dt 2026-10-20
docker compose -f infra/docker-compose.yml exec -T airflow-scheduler python -m dq.raw_checks --stage quality --dt 2026-10-20
```
