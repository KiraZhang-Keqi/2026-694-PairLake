# Warehouse contract (star schema + meta)

| | |
|---|---|
| Issue | #23 |
| Status | **Approved by C (Maggie), 2026-10-22.** A, B and D approve through the review of the sign-off PR. Any later change is announced on #23. |
| Input | [staging.md](staging.md) (prices), [curated.md](curated.md) (pairs) |
| Star schema | DuckDB, `/opt/warehouse/pairlake.duckdb` (shared `warehouse` volume, #15) — DDL in #32 |
| Meta schema | PostgreSQL, database `pairlake`, schema `meta` — DDL in #24 |

## Rules

1. Every fact has **`variant_key`** (→ `dim_variant`) and **`run_id`**. Before/after = same query, two variant keys.
2. Surrogate keys are `INTEGER`; date keys are `INTEGER yyyymmdd` (e.g. `20240610`).
3. Securities are joined **as of the trade date** through `dim_security` (SCD2). A ticker alone is never a key
   (`FB` = Meta until 2022-06-08, an ETF since 2025-06).
4. Loads are idempotent: **delete-then-insert** in one transaction by `variant_key` + the loaded date range
   (prices: + `date_key`; curated: + window). Loading the same input twice gives the same counts (#33).

## Star schema

```mermaid
erDiagram
    dim_date ||--o{ fact_daily_price : date_key
    dim_security ||--o{ fact_daily_price : security_key
    dim_variant ||--o{ fact_daily_price : variant_key
    dim_sector ||--o{ dim_security : sector_key

    dim_variant ||--o{ fact_pair_funnel : variant_key
    dim_variant ||--o{ fact_pair_stats : variant_key
    dim_variant ||--o{ fact_signal : variant_key
    dim_variant ||--o{ fact_backtest_result : variant_key
    dim_security ||--o{ fact_pair_funnel : "security_key_a / _b"
    dim_security ||--o{ fact_pair_stats : "security_key_a / _b"
    dim_sector ||--o{ fact_pair_funnel : sector_key
    dim_date ||--o{ fact_pair_funnel : formation_end_key
    dim_date ||--o{ fact_pair_stats : formation_end_key
    dim_date ||--o{ fact_signal : date_key
    dim_date ||--o{ fact_backtest_result : test_start_key

    dim_date {
        int date_key PK
        date date
        int year
        int quarter
        int month
        int day_of_week
        bool is_trading_day
        bool is_month_end
    }
    dim_sector {
        int sector_key PK
        string sector_name
    }
    dim_security {
        int security_key PK
        string security_id
        string ticker
        bigint cik
        string name
        int sector_key FK
        date valid_from
        date valid_to
        bool is_current
        date delisted_on
    }
    dim_variant {
        int variant_key PK
        string variant_id
        string source
        string cleaning_profile
        bool split_adjust
        string gap_policy
        bool ticker_mapping
        bool dq_exclusions
        string universe_mode
    }
    fact_daily_price {
        int variant_key FK
        int security_key FK
        int date_key FK
        double open
        double high
        double low
        double close
        double adj_close
        bigint volume
        double split_factor
        double ret_1d
        bool is_filled
        string run_id
    }
    fact_pair_funnel {
        int variant_key FK
        string pair_id
        int security_key_a FK
        int security_key_b FK
        int sector_key FK
        int formation_end_key FK
        string stage_reached
        string reject_reason
        string reject_detail
        double corr
        double coint_pvalue
        string run_id
    }
    fact_pair_stats {
        int variant_key FK
        string pair_id
        int security_key_a FK
        int security_key_b FK
        int formation_end_key FK
        double hedge_ratio
        double coint_pvalue
        double half_life
        string run_id
    }
    fact_signal {
        int variant_key FK
        string pair_id
        string param_set_id
        int date_key FK
        double zscore
        string signal
        int position
        string run_id
    }
    fact_backtest_result {
        int variant_key FK
        string pair_id
        string param_set_id
        int test_start_key FK
        int n_trades
        double total_return
        double sharpe
        double max_drawdown
        double worst_day
        string run_id
    }
```

The diagram shows the key columns; the tables below are complete.

## Dimensions

### `dim_date` — one row per calendar day
| Column | Type | Notes |
|---|---|---|
| `date_key` | INTEGER PK | `yyyymmdd` |
| `date` | DATE | |
| `year`, `quarter`, `month`, `day`, `day_of_week` | INTEGER | `day_of_week` 1 = Monday |
| `is_trading_day` | BOOLEAN | from `processed/calendar/` (NYSE, #31) |
| `is_month_end` | BOOLEAN | last trading day of the month |

### `dim_sector` — one row per sector
| Column | Type | Notes |
|---|---|---|
| `sector_key` | INTEGER PK | |
| `sector_name` | VARCHAR UNIQUE | e.g. `Technology`, `Utilities`, `Financials` |

SIC ranges per sector live in `config/sic_to_sector.csv` (#27), not in the dimension, because one sector
spans several ranges (Technology = 3570–3579, 3600–3699, 7370–7379).

### `dim_security` — SCD Type 2, one row per security per version (#34)
| Column | Type | Notes |
|---|---|---|
| `security_key` | INTEGER PK | surrogate, one per version |
| `security_id` | VARCHAR | **stable across ticker changes**: `CIK<cik>` when a CIK exists, else `T<first ticker>` (e.g. FDIC filers `TFRC`) |
| `ticker` | VARCHAR | symbol valid in `[valid_from, valid_to]` |
| `cik` | BIGINT | nullable |
| `name` | VARCHAR | |
| `sector_key` | INTEGER FK | |
| `valid_from` | DATE | |
| `valid_to` | DATE | `9999-12-31` for the open version |
| `is_current` | BOOLEAN | |
| `delisted_on` | DATE | last trading day on the primary exchange, null if listed |

A new version starts when `ticker`, `name` or `sector_key` changes. Example: Meta (`CIK1326801`) has
`FB` valid to 2022-06-08 and `META` from 2022-06-09. The as-of query for 2022-01-01 returns `FB`, for
2023-01-01 `META`. The ETF that reuses `FB` from 2025 gets a **different** `security_id`.

Merge rules (`merge_dim_security` in `warehouse/init_db.py`, tested in `tests/test_dim_security_scd2.py`):

* **Ticker change** (`config/ticker_changes.csv` or `raw/ticker_changes`): the security gets one segment per ticker;
  a change that arrives later splits the existing segment, and the existing version keeps its key.
* **`name` / `sector_key` change** (new securities snapshot): the version open at the load's `--as-of` date (default:
  the run day) is closed (`valid_to` = as-of − 1, `is_current` = false) and a new version opens on the as-of date.
  Segments that ended before the as-of date keep the attributes they were recorded with.
* **`cik`, `delisted_on`** are corrections, not history: overwritten on every version of the security.
* Exactly one `is_current` version per `security_id`, no overlapping validity ranges, `security_key` never reused or
  changed. Re-running with the same input changes nothing.

### `dim_variant` — one row per data variant
| Column | Type | Notes |
|---|---|---|
| `variant_key` | INTEGER PK | |
| `variant_id` | VARCHAR UNIQUE | e.g. `yf_splitadj_survivors` |
| `source`, `cleaning_profile`, `universe_mode` | VARCHAR | see [staging.md](staging.md#data-variants) |
| `split_adjust`, `ticker_mapping`, `dq_exclusions` | BOOLEAN | |
| `gap_policy` | VARCHAR | |
| `description` | VARCHAR | one line for the dashboard |
| `config_hash` | VARCHAR | copied from `meta.data_variants`; a changed hash = the variant definition changed |

Loaded from `meta.data_variants` (#32). `variant_key` never changes once assigned.

## Facts

| Table | Grain (unique) | Source | Loader |
|---|---|---|---|
| `fact_daily_price` | `(variant_key, security_key, date_key)`, enforced by the loader (no primary key, see changelog) | `processed/prices/` | #33 |
| `fact_pair_funnel` | `(variant_key, pair_id, formation_end_key)` | `curated/pair_funnel/` | #44 |
| `fact_pair_stats` | `(variant_key, pair_id, formation_end_key)` | `curated/pair_stats/` | #44 |
| `fact_signal` | `(variant_key, pair_id, param_set_id, date_key)` | `curated/signals/` | #44 |
| `fact_backtest_result` | `(variant_key, pair_id, param_set_id, test_start_key)` | `curated/backtest/` | #44 |

Columns are the curated / staging columns with these substitutions:

* `variant_id` → `variant_key`
* `ticker`, `ticker_a`, `ticker_b` → `security_key`, `security_key_a`, `security_key_b` (as-of `trade_date`,
  or as-of `formation_end` for pair tables). `pair_id` is kept as the readable key.
* `sector` → `sector_key`
* dates → `*_key` (`trade_date` → `date_key`, `formation_end` → `formation_end_key`, `test_start` → `test_start_key`);
  the other window dates stay as DATE columns
* `source_ticker` is kept in `fact_daily_price` (audit for the ticker-change scenario)

**Row-count requirement (≥ 1 M, #19):** counted on the whole `fact_daily_price` table (the course rule: "your primary
table"). 2022–2024, six variants: 3,684,899 rows.

## Meta schema (PostgreSQL)

Written by every job through `dq/meta_log.py` (#24). The dashboard's issue inspector, audit trail and
before/after pages read from here and from the facts.

```mermaid
erDiagram
    data_variants ||--o{ pipeline_runs : variant_id
    pipeline_runs ||--o{ dq_check_results : run_id
    dataset_registry ||--o{ dq_check_results : dataset_id
    dq_check_results ||--o{ dq_issue_impact : "issue_id = result_id"
    data_variants ||--o{ dq_issue_impact : variant_id
```

### `meta.dataset_registry` — one row per dataset in the contracts
| Column | Type | Notes |
|---|---|---|
| `dataset_id` | TEXT PK | e.g. `raw.prices.yfinance`, `staging.prices`, `curated.pair_funnel`, `wh.fact_daily_price` |
| `layer` | TEXT | `raw` / `staging` / `curated` / `warehouse` / `quarantine` |
| `location` | TEXT | S3 path pattern or `duckdb:<table>` |
| `format` | TEXT | `parquet` / `duckdb` |
| `partition_cols` | TEXT[] | |
| `primary_key` | TEXT[] | |
| `price_basis` | TEXT | raw prices only: `unadjusted` / `split_adjusted_at_ingest` |
| `owner` | TEXT | `A`–`D` |
| `contract_doc` | TEXT | e.g. `docs/contracts/staging.md` |

### `meta.data_variants` — one row per variant (#67)
| Column | Type | Notes |
|---|---|---|
| `variant_id` | TEXT PK | |
| `source`, `cleaning_profile`, `universe_mode`, `gap_policy` | TEXT | |
| `split_adjust`, `ticker_mapping`, `dq_exclusions` | BOOLEAN | |
| `description` | TEXT | |
| `config_hash` | TEXT | hash of the entry in `config/variants.yml`; a changed hash = changed variant |
| `created_at` | TIMESTAMPTZ | |

### `meta.pipeline_runs` — one row per task run
| Column | Type | Notes |
|---|---|---|
| `run_id` | TEXT PK | unique per task run, e.g. `<dag_id>.<task_id>.<logical_date>.<try>`; same value written into every output row |
| `dag_id`, `task_id` | TEXT | |
| `variant_id` | TEXT FK | null for variant-independent tasks (ingestion) |
| `logical_date` | DATE | |
| `started_at`, `ended_at` | TIMESTAMPTZ | |
| `status` | TEXT | `running` / `success` / `failed` / `blocked` / `skipped` |
| `rows_in`, `rows_out`, `rows_quarantined` | BIGINT | |
| `error` | TEXT | |
| `git_sha` | TEXT | code version |

### `meta.dq_check_results` — one row per check per run per failure group
A passing check writes **one** row (`passed = true`, ticker null). A failing check writes one row per
`(ticker, date range)` it failed on, so each failure is an **issue** that #69 can link to pairs.

| Column | Type | Notes |
|---|---|---|
| `result_id` | BIGSERIAL PK | = `issue_id` when `passed = false` |
| `run_id` | TEXT FK | |
| `variant_id` | TEXT FK | null for raw checks |
| `dataset_id` | TEXT FK | |
| `check_name` | TEXT | e.g. `price_jump`, `missing_days`, `after_delist` |
| `severity` | TEXT | `critical` / `major` / `minor` |
| `action` | TEXT | `block` / `quarantine` / `fix` / `warn` — **what was actually done** |
| `passed` | BOOLEAN | |
| `rows_checked`, `rows_failed` | BIGINT | |
| `ticker` | TEXT | null on summary rows |
| `date_from`, `date_to` | DATE | affected trade dates |
| `detail` | JSONB | e.g. `{"ret_1d": -0.899, "split_on_day": true, "ratio": 10}` |
| `quarantine_path` | TEXT | where the failed rows went, if any |
| `checked_at` | TIMESTAMPTZ | |

Default action by severity: `critical` → `block` or `quarantine`, `major` → `quarantine` or `fix`,
`minor` → `warn`. The check defines its action; the variant's `dq_exclusions` can downgrade soft checks to `warn`.

### `meta.dq_issue_impact` — one row per issue × affected pair × variant × formation window (#69)
| Column | Type | Notes |
|---|---|---|
| `impact_id` | BIGSERIAL PK | |
| `issue_id` | BIGINT FK | → `dq_check_results.result_id` |
| `variant_id` | TEXT FK | variant in which the pair was affected |
| `baseline_variant_id` | TEXT FK | variant the verdict is compared with (where the issue is handled) |
| `pair_id` | TEXT | |
| `ticker` | TEXT | the pair's ticker that had the issue |
| `overlap_days` | INT | days of the issue inside the pair's formation or test window |
| `stage_affected` | TEXT | `screening` (formation window) / `trading` (test window) |
| `stage_before`, `stage_after` | TEXT | `stage_reached` in `variant_id` vs. `baseline_variant_id` |
| `sharpe_before`, `sharpe_after` | DOUBLE PRECISION | default `param_set_id` |
| `verdict_changed` | BOOLEAN | `stage_before ≠ stage_after` or Sharpe changed sign |
| `run_id` | TEXT FK | |
| `formation_end` | DATE | the pair's formation window; its Sharpe values come from that window's own backtest (first test period after it). NULL in rows written before 2026-12-04 |

Example (#69 DoD): the NVDA split on 2024-06-10 is one `price_jump` issue; impact has one row per NVDA
pair of every formation window that covers the split (2023-06-01 → 2024-06-28 on the dev run), comparing
`yf_raw_survivors` with `yf_splitadj_survivors`.

## Change log

| Date | Change |
|---|---|
| 2026-10-09 | First draft from prototype findings (#66) |
| 2026-11-17 | DDL in `warehouse/ddl.sql` (#32): `dim_variant.config_hash` added; FKs documented, not declared (DuckDB blocks UPDATE/DELETE on referenced rows, which SCD2 and delete-then-insert need) |
| 2026-11-18 | Dashboard summary tables (#46) in `warehouse/summaries.sql`: `summary_variant_compare`, `summary_issue_impact`, `summary_issue_list`, `summary_pair_audit`, `summary_dq_daily`, `summary_pair_zscore`, `summary_scenarios`, plus `meta_*` snapshot tables and `meta.*` views over them. Derived, rebuilt on every refresh; no fact or dimension changed |
| 2026-10-22 | Sign-off by C (owner): meta tables re-checked column by column against `warehouse/meta_ddl.sql` (#24, merged) — no differences; pair fact grains match the curated contract (#22, PR #96). No content changes. |
| 2026-11-29 | Row-count requirement counted on the whole `fact_daily_price` table, no longer on one variant (one yfinance variant has ~853k rows in 2022–2024). Decided by Kira, approved by C (owner) |
| 2026-11-29 | `fact_daily_price` has no PRIMARY KEY: its index took ~110 MiB of the 290 MiB file (course target ≈ 256 MB). The grain stays unique, enforced by `load_prices.py` (`unique_key` check, delete-then-insert per window). `apply_ddl` rebuilds older files once, in one transaction (2026-12-03: a stop mid-way no longer leaves an empty table). Decided by Kira, approved by C (owner) |
| 2026-11-29 | `dim_security` SCD2 merge rules (#34): name / sector changes open a new version at the load's as-of date; `cik` / `delisted_on` are overwritten. No column changes |
| 2026-12-04 | `meta.dq_issue_impact.formation_end` (DATE) added: a pair screened in several formation windows has one impact row per window. `dq/impact.py` adds the column to older databases (`ALTER TABLE … ADD COLUMN IF NOT EXISTS`); `summary_issue_impact` carries it, the dashboard filters by window (#9) |
