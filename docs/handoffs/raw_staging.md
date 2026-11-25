# Handoff: raw + staging layers → DAG, warehouse, pairs

Owner of raw + staging: **Kira** (#3, #5; shared #2, #4 with Maggie). State as of 2026-10-20, dev universe
(191 tickers, 2022-01-01 → 2024-12-31). Contracts: [raw.md](../contracts/raw.md), [staging.md](../contracts/staging.md),
[warehouse.md › Meta schema](../contracts/warehouse.md#meta-schema-postgresql). Sources: [sources.md](../sources.md).
Variants: [variants.md](../variants.md). DQ framework: [dq/README.md](../../dq/README.md).

All commands run inside the Airflow image (`PYTHONPATH=/opt/airflow`); from a laptop prefix them with
`docker compose -f infra/docker-compose.yml exec -T airflow-scheduler`. One-time setup after `make up`:

```bash
make meta                                                          # meta schema + dataset registry
python -m dq.variants                                              # config/variants.yml -> meta.data_variants
spark-submit /opt/airflow/spark_jobs/trading_calendar.py build     # processed/calendar/ (2015-2027)
```

---

## Tanvi — DAG v1 (#35), idempotency/backfill (#36), failure handling (#38)

### Exit codes (every CLI below)

| Code | Meaning | `meta.pipeline_runs.status` | DAG behaviour |
|---|---|---|---|
| 0 | ok (warn-level check failures allowed, they are logged) | `success` | continue |
| 1 | unexpected error (exception, network after retries, …) | `failed` | Airflow retry (`retries=2`) |
| 2 | a DQ check with action **block** failed | `blocked` | fail the task, skip downstream, **do not retry** (data, not infra) |

`quarantine` / `fix` / `warn` never change the exit code; their results are in `meta.dq_check_results`.
For #38: a non-zero exit is the only signal you need; to tell 1 from 2 in the DAG use
`BashOperator(..., skip_on_exit_code=None)` and check `meta.pipeline_runs.status`, or wrap the call so exit 2
raises `AirflowFailException` (no retry).

### run_id

Pass Airflow's identity so every output row and meta row joins back to the task run
(contract: `<dag_id>.<task_id>.<logical_date>.<try>`):

```
--run-id "{{ dag.dag_id }}.{{ task.task_id }}.{{ ds }}.{{ ti.try_number }}"
```

If one task id runs several variants (params / mapped tasks), put the variant into the task part, otherwise two
variants on the same day collide on the primary key:
`--run-id "{{ dag.dag_id }}.{{ task.task_id }}__{{ params.variant }}.{{ ds }}.{{ ti.try_number }}"`
(task ids may contain dots/underscores; `meta_log.parse_run_id` handles it). Re-using a run_id (retry with the same
try number) resets that meta row instead of failing. Raw ingestion uses the run_id's logical date as its
`dt=` partition, so a backfill of `ds = 2024-06-10` writes `raw/.../dt=2024-06-10/`.

### Tasks in order

`R` = `--run-id "<as above>"`, `V` = `--variant {{ params.variant }}`.

| # | Task | Command | Writes (lake) | Writes (meta) |
|---|---|---|---|---|
| 0 | `register_variants` (DAG start) | `python -m dq.variants` (`--check` to only verify) | — | `data_variants` |
| 1 | `extract` | `python -m ingestion.prices --start {{ ds }} --end {{ ds }} --source yfinance R` | `raw/prices/source=yfinance/dt={{ ds }}/` | `pipeline_runs`, `dq_check_results` (`failed_tickers_pct`, `row_count_gt`) |
| 1b | `extract_actions` (can be weekly) | `python -m ingestion.corporate_actions R` | `raw/corporate_actions/…/dt={{ ds }}/` | runs + `split_spot_check`, `failed_tickers_pct` |
| 1c | `extract_securities` (can be weekly) | `python -m ingestion.securities R` | `raw/securities/`, `raw/ticker_changes/` | runs + `sector_coverage`, `delisted_price_coverage` |
| 2 | `validate_schema` | `python -m dq.raw_checks --stage schema --source yfinance R` | `quarantine/raw/prices/…/schema_matches/` on failure | runs + `schema_matches`, `row_count_gt` per file — **block** |
| 3 | `quality_checks_raw` | `python -m dq.raw_checks --stage quality --source yfinance R` | `quarantine/raw/prices/…/not_null/` | runs + `not_null`, `unique_key`, `value_between`, `high_low_consistent`, `failed_tickers_pct` |
| 4a | `spark_clean_adjust` (1/2) | `spark-submit /opt/airflow/spark_jobs/clean_prices.py V --date {{ ds }} R` | `processed/prices_clean/variant_id=…/dt={{ ds }}/`, `quarantine/staging/…` | runs + `schema_matches` (block), `not_null_key`, `unique_key`, `not_null`, `positive_price` |
| 4b | `spark_clean_adjust` (2/2) | `spark-submit /opt/airflow/spark_jobs/adjust_prices.py V --date {{ ds }} R` | `processed/prices/variant_id=…/dt={{ ds }}/`, `processed/flags/big_moves/…`, `quarantine/staging/…` | runs + `universe_filter`/`after_delist`, `price_jump`, `security_unknown`, final `not_null`/`unique_key` (block) |
| 5 | `quality_checks_staging` | `spark-submit /opt/airflow/spark_jobs/trading_calendar.py check V --start {{ macros.ds_add(ds, -30) }} --end {{ ds }} R` | — | runs + one `missing_days` row per gap, `missing_days_pct` |
| 6 | `load_duckdb` | Maggie's `warehouse/load_prices.py V --start <previous trading day> --end {{ ds }}` (#33; see the gap note below) | DuckDB | runs |
| 7 | `update_metadata` | `python -m dq.variants --check` + `meta_log.log_run_end` of the DAG-level run | — | `pipeline_runs` |

Notes:
* 4a and 4b can be one Airflow task (`bash -c "clean ... && adjust ..."`) or two; two give separate retries.
  Both are per variant; fan out with one task per variant id from `config/variants.yml`.
* `--date` / `--start --end` are inclusive. `adjust_prices` reads 30 days before the window (`--lookback-days`) so
  `ret_1d` and `ffill_1` are right on the first day.
* **Gaps in daily runs:** a missing day can only be filled when the next row arrives. For variants with `ffill_1` a run
  for day *t* therefore also rewrites the previous trading day. Load both days into DuckDB (task 6), otherwise filled
  rows never reach the warehouse. Issues on that day are logged again under the new run_id.
* **New split:** `split_factor` / `adj_close` of every earlier day change when a split happens. Re-run the variant's full
  window when `corporate_actions` brings a new split; a daily run alone leaves the older partitions on the old factor.
* Task 5 needs a window: a gap is only visible between two rows. With a 30-day window every daily run re-logs the
  open gaps of the last 30 days under its own run_id (expected; #69 should de-duplicate on `(ticker, date_from,
  date_to, variant_id)`).
* Holidays: `ingestion.prices` blocks (`row_count_gt`) only when the window contains an NYSE trading day, so a run
  on a holiday exits 0 with 0 rows. Downstream Spark jobs then simply write no partition.
* Backfill / idempotency (#36): raw is append-only (same window + same `dt` replaces its own files); every staging
  job overwrites exactly the `(variant_id, dt)` partitions of its window, so re-running a day gives identical row
  counts (verified: `yf_raw_survivors` run 3× → 136,613 rows, one `run_id`).
* Failures to simulate for #38: delete a column in a raw file → `validate_schema` exit 2; unset MinIO → exit 1.

### Expected runtime (dev universe, laptop, Spark `local[*]`, 2 GB driver)

| Step | Full window 2022–2024 | One day |
|---|---|---|
| `ingestion.prices` (191 tickers, yfinance) | 16 s | ~5 s |
| `ingestion.corporate_actions` (full history) | 1 min 50 s | same |
| `ingestion.securities` (manual only / + SEC SIC lookups) | < 1 s / ≈ 30 s | same |
| `dq.raw_checks` schema + quality | 2–3 s each | 2–3 s each |
| `clean_prices.py` per variant | ≈ 40 s | ≈ 25 s (Spark start-up dominates) |
| `adjust_prices.py` per variant | 1.5 min (`yf_raw_survivors`, measured) to ~5 min (clean variants: gap fill) | ≈ 40 s |
| `trading_calendar.py check` per variant | ≈ 30 s | ≈ 25 s |

---

## Maggie — warehouse (#32, #33), variants (#67), impact (#69)

### What to load: `processed/prices/`

```
s3a://lake/processed/prices/variant_id=<variant_id>/dt=<trade_date YYYY-MM-DD>/part-*.parquet   (Spark)
s3://lake/processed/prices/variant_id=<variant_id>/dt=<trade_date>/*.parquet                    (DuckDB)
```

* **Primary key** `(variant_id, ticker, trade_date)` (unique, checked with action block before writing).
* **Partitioning** `variant_id` / `dt` (= `trade_date`); one file per `dt`, rows sorted by `(ticker, trade_date)`.
* Schema (exactly [staging.md](../contracts/staging.md#processedprices)):
  `ticker STRING, source_ticker STRING, trade_date DATE, open, high, low, close, adj_close DOUBLE, volume BIGINT,
  split_factor DOUBLE, ret_1d DOUBLE (null on a ticker's first row), is_filled BOOLEAN, variant_id STRING, run_id STRING`.
  `variant_id` is both a partition and a column; with DuckDB use `hive_partitioning = false` or `union_by_name`,
  or just select the data column.
* `close` is the **unadjusted traded price**; `adj_close` is what pairs use.
* Do not load `processed/prices_clean/` — it is an internal hand-off on the source's price basis.
* Other staging datasets for the warehouse: `processed/calendar/` (one row per calendar day, `is_trading_day`) →
  `dim_date`; `config/sic_to_sector.csv` + `raw/securities` → `dim_sector`/`dim_security`;
  `raw/ticker_changes/source=manual/` → SCD2 for FB → META (#34).

Loading one day for one variant (#33):

```sql
-- DuckDB, inside the delete-then-insert transaction
SELECT * FROM read_parquet('s3://lake/processed/prices/variant_id=yf_clean_survivors/dt=2024-06-10/*.parquet');
```

### Latest run per variant

The `run_id` on every row is the `adjust_prices` run that wrote it. Latest successful run per variant:

```sql
SELECT DISTINCT ON (variant_id) variant_id, run_id, ended_at, rows_in, rows_out, rows_quarantined
FROM meta.pipeline_runs
WHERE task_id LIKE 'adjust_prices%' AND status = 'success'
ORDER BY variant_id, ended_at DESC;
```

or `dq.meta_log.latest_run("adjust_prices__<variant_id>", variant_id)` for manual runs (Airflow runs: pass your
task id).

### Meta tables + helpers (`dq/meta_log.py`, #24)

| Helper | Use |
|---|---|
| `log_run_start(task_id, variant_id=, logical_date=, run_id=)` → `run_id` | start of every loader |
| `log_run_end(run_id, rows_in, rows_out, rows_quarantined, status, error)` | end |
| `log_check(...)` / `log_checks([...])` → `result_id`s | your warehouse checks |
| `log_impact(issue_id, variant_id, pair_id, ticker, ...)` → `impact_id` | #69 |
| `register_datasets()` | `make meta` does it; add new `wh.*` rows to `DATASETS` |
| `latest_run(task_id, variant_id)` | above |
| `dq.variants.load()` / `get_variant(id)` | `dim_variant` (#32) — or read `meta.data_variants` |

All five meta tables exist with the exact contract columns (`make meta`, checked 63/63 columns). `config_hash`
in `meta.data_variants` changes when a variant's definition changes.

### Issue rows for #69

Every failing row-level check writes **one row per ticker and date range** to `meta.dq_check_results`
(`passed = false`, `ticker`, `date_from`, `date_to`, `variant_id`, `run_id`; `result_id` = `issue_id`).
Quarantined rows carry the same id in `dq_result_id`.

```sql
SELECT result_id AS issue_id, variant_id, check_name, ticker, date_from, date_to, action, detail
FROM meta.dq_check_results
WHERE NOT passed AND ticker IS NOT NULL AND variant_id IS NOT NULL
  AND check_name IN ('price_jump', 'missing_days', 'after_delist', 'high_low_consistent', 'positive_price', 'not_null');
```

| Check | Where | Typical issue |
|---|---|---|
| `price_jump` (`detail.reason = split_not_adjusted`, `split_on_day = true`) | `adjust_prices` | NVDA 2024-06-10 in `yf_raw_survivors` — the #69 DoD example |
| `price_jump` (no split) | `adjust_prices` | ENLT 2023-02-10, WAL 2023-03-13, … |
| `after_delist` | `adjust_prices`, pit only | FRCB 2023-05-01 → 2024-12-31 |
| `missing_days` (one row per gap) | `trading_calendar.py check` | none in real yfinance data; #74 injects them |
| `universe_filter` (`warn`, detail lists dropped tickers) | survivors only | FRCB, SBNY |

Re-runs write new rows under a new `run_id`; take the latest run per variant (query above) before linking.

---

## Anjaneya — pairs (#39–#43, #68)

**Develop on `yf_clean_survivors`** (all fixes, today's listed tickers: 188 tickers, 135,764 rows). Use
`yf_raw_survivors` vs `yf_splitadj_survivors` for the split scenario and `yf_clean_survivors` vs `yf_clean_pit` for
survivorship. `tiingo_clean_survivors` appears once the Tiingo key is set.

### Columns

| Column | Use |
|---|---|
| `adj_close` | **the** price for correlation, cointegration, spreads, backtests. Split-adjusted when the variant has `split_adjust`; = `close` in `yf_raw_survivors` (so NVDA shows −90 % on 2024-06-10 there, on purpose) |
| `ret_1d` | `adj_close / lag(adj_close) − 1` per ticker; null on the first row; spans gaps when `gap_policy = none` |
| `is_filled` | true on rows created by `ffill_1` (copy of the previous price, `ret_1d = 0`, `volume = 0`). Exclude them if you need real observations only (`n_obs`) |
| `ticker` | stable symbol after ticker mapping; `source_ticker` = raw symbol |
| `close` | real traded price (unadjusted) — do not use for returns |

### Known data caveats

| Ticker | What | Effect |
|---|---|---|
| SIVB | no data in yfinance at all | absent from every yf variant; Tiingo may have it (pending) |
| SBNY | yfinance has only OTC rows 2024-08-15 → 2024-12-31 (after the 2023-03-10 delisting) | dropped in survivors; in pit all 96 rows are `after_delist` → SBNY has **0 rows** |
| FRCB (First Republic) | full history incl. OTC sub-penny prices after 2023-04-28 | dropped in survivors; pit keeps 2022-01-03 → **2023-04-27** (331 rows): the −43 % crash on the real last day (04-28) is quarantined by `price_jump` (open question 2) |
| FB / META | yfinance serves the whole history under `META`; ticker mapping changes no row | one continuous `META` history in every variant |
| ENLT | yfinance rows before 2023-02-10 are on a different price basis (+583 % jump the day it listed on Nasdaq) | flagged `price_jump`; quarantined in clean variants. Exclude ENLT before 2023-02-10 |
| real > 40 % moves (APP, ARM, BE, CRDO, RDDT, TSEM, WAL) | genuine market moves | in clean variants they are **quarantined and then filled** (`is_filled`, `ret_1d = 0`) — see open question 2 |
| 13 late listings (ARM, RDDT, GEV, …) | history starts inside the window | not gaps; `insufficient_history` in the funnel |
| Utilities sector | SIC 4900–4999 includes pipelines (KMI, WMB, OKE, …) and refuse (WM, RSG, …) | pairs across these are "same sector" by our rule (#19) — see open question 3 |

### Read snippets

Spark:
```python
from spark_jobs.common.spark import get_spark
spark = get_spark("pairs")
px = (spark.read.parquet("s3a://lake/processed/prices/variant_id=yf_clean_survivors/")
      .where("trade_date BETWEEN '2022-01-01' AND '2023-12-31' AND NOT is_filled")
      .select("ticker", "trade_date", "adj_close", "ret_1d"))
```

DuckDB (inside the stack; MinIO credentials from `infra/.env`):
```python
import duckdb, os
con = duckdb.connect()
con.execute(f"""CREATE SECRET (TYPE S3, KEY_ID '{os.environ["MINIO_ROOT_USER"]}', SECRET '{os.environ["MINIO_ROOT_PASSWORD"]}',
                ENDPOINT 'minio:9000', URL_STYLE 'path', USE_SSL false, REGION 'us-east-1')""")
wide = con.sql("""
    PIVOT (SELECT ticker, trade_date, adj_close
           FROM read_parquet('s3://lake/processed/prices/variant_id=yf_clean_survivors/*/*.parquet'))
    ON ticker USING first(adj_close) ORDER BY trade_date""").df()
```

---

## Open questions and blockers

| # | Question / blocker | Owner | Needed for |
|---|---|---|---|
| 1 | **`TIINGO_API_KEY` and `SEC_USER_AGENT` are not in `infra/.env` yet.** Without them: no `tiingo_clean_survivors` data (#73), no SIVB/SBNY history for pit, SEC sectors not ingested (#27 DoD), Tiingo limits unverified (#18). Code is ready; one run each. | Kira | #18, #26, #27, #73, #53 |
| 2 | `price_jump` in the clean profile quarantines **genuine** > 40 % moves (APP, ARM, WAL, …) and `ffill_1` then fills them with `ret_1d = 0`. **The jump does not disappear: it moves to the next real row, unflagged** (ARM 2024-02-08 +48 % → 2024-02-09 +50 %). Final output still has 9 rows with abs(`ret_1d`) > 40 % in `yf_clean_survivors` and 11 in `yf_clean_pit`. Only warning is no full answer either: #72 (missing split) and #74 (×100 price) need a quarantine. Proposal: use the #54 classes (real market move → warn and keep; data error / missing split → quarantine). | Anjaneya (D) with Maggie (contract) | #39–#43 results |
| 3 | SIC 4900–4999 = Utilities puts pipelines and refuse companies with power utilities (GICS: Energy / Industrials). Keep the #19 rule or split? | Anjaneya | #39 pair generation |
| 4 | Point-in-time variant gets SIVB/SBNY pre-delist history only from Tiingo. Allow a mixed-source pit variant (`yf_clean_pit` + Tiingo for missing delisted names), or keep sources pure? **Decided 2026-11-25 (Kira): sources stay pure; new variant `tiingo_clean_pit`.** | Anjaneya (#53) + Maggie | #53 survivorship |
| 5 | Daily gap check needs a window (30 days proposed) and re-logs open gaps every run. OK for #69 if it de-duplicates on `(variant_id, ticker, date_from, date_to)`? | Tanvi + Maggie | #35, #69 |
| 6 | Run `corporate_actions` and `securities` daily (2 min) or weekly? Splits announced between runs are still caught by the "known at ingestion" rule only if actions are at least as fresh as prices. Recommendation: daily for actions, weekly for securities. | Tanvi | #35 |
| 7 | Run-id convention for per-variant tasks (above) | Tanvi | #35 |
| 8 | Fixed 2026-11-24 (#30): a re-run that produces no rows for a `dt` now removes the old partition. It had been hit: `big_moves` of `yf_raw_survivors` kept 41 FRCB rows of an earlier run. | Kira | #36 |
| 9 | yfinance drops the whole history of companies acquired later (CMA, QRVO, SEE, DAY, WBD return 0 rows today). Keep the 2026-10-20 raw ingestion; never rebuild raw from a fresh download for the dev window. | everyone | reproducibility |
