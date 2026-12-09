# Lineage and decision flow (#59)

Two diagrams: **where each dataset comes from** (one line per dataset, source → raw → staging → curated → DuckDB →
dashboard), and **what happens when a check fails** (severity → automatic action → quarantine / block / fix / warn
→ impact on pairs). The first is the architecture slide; the node table below links every node to its contract.
Check names, severities and actions include those reported as logged in `meta.dq_check_results` on 2026-12-09, not
only the planned ones. The team snapshot itself did not include the original PostgreSQL metadata history, so
the reported records require independent verification in the originating environment.
The diagrams describe logical lineage, not a guarantee that every job runs in one process or that metadata is
populated in every environment.

## 1. Dataset lineage

```mermaid
flowchart LR
  subgraph SRC["Sources"]
    YF["yfinance<br/>prices + splits"]
    TI["Tiingo<br/>prices (dev + delisted)"]
    SEC["SEC bulk files<br/>tickers · CIK · sector"]
    MAN["manual CSVs<br/>delisted · ticker changes"]
  end
  subgraph RAW["RAW · MinIO s3://lake/raw (append-only)"]
    RPY["raw/prices<br/>source=yfinance"]
    RPT["raw/prices<br/>source=tiingo"]
    RCA["raw/corporate_actions"]
    RSE["raw/securities<br/>source=sec · manual"]
    RTC["raw/ticker_changes"]
  end
  subgraph STG["STAGING · Spark, one output per variant"]
    CAL["processed/calendar<br/>NYSE days"]
    PCL["processed/prices_clean<br/>variant_id=…"]
    PPX["processed/prices<br/>variant_id=… (adjusted, ret_1d)"]
    FLG["processed/flags/big_moves"]
  end
  subgraph CUR["CURATED · Spark pair jobs, per variant × formation window"]
    PF["pair_funnel"]
    PS["pair_stats"]
    SG["signals"]
    BT["backtest"]
  end
  subgraph WH["WAREHOUSE · DuckDB star schema"]
    DIM["dim_date · dim_security (SCD2)<br/>dim_sector · dim_variant"]
    FDP["fact_daily_price"]
    FCU["fact_pair_funnel · fact_pair_stats<br/>fact_signal · fact_backtest_result"]
    SUM["summary_* tables"]
  end
  APP["Dashboard<br/>summary · impact analysis<br/>issue inspector · audit trail"]
  Q[("QUARANTINE<br/>s3://lake/quarantine/raw|staging")]
  META[("META · PostgreSQL<br/>pipeline_runs · dq_check_results<br/>dq_issue_impact")]

  YF -->|ingestion/prices.py| RPY
  TI -->|ingestion/prices.py --source tiingo| RPT
  YF -->|ingestion/corporate_actions.py| RCA
  SEC -->|ingestion/securities.py| RSE
  MAN -->|ingestion/securities.py| RSE
  MAN --> RTC
  RPY & RPT -->|clean_prices.py| PCL
  CAL --> PPX
  PCL -->|adjust_prices.py| PPX
  RCA & RTC & RSE --> PPX
  PPX --> FLG
  PPX -->|pair_candidates · pair_cointegration| PF & PS
  PS -->|pair_signals.py| SG
  SG -->|pair_backtest.py| BT
  RSE & CAL -->|init_db.py| DIM
  PPX -->|load_prices.py| FDP
  PF & PS & SG & BT -->|load_curated.py| FCU
  FDP & FCU & DIM & META -->|refresh_summaries.py| SUM
  SUM --> APP
  META --> APP

  RPY & RPT -. "quarantine rows" .-> Q
  PCL & PPX -. "quarantine rows" .-> Q
  RAW -. "checks" .-> META
  STG -. "checks" .-> META
  FDP & FCU -. "checks (block)" .-> META
  FCU -. "dq/impact.py: issue → pairs" .-> META

  classDef src fill:#DCE8F2,stroke:#1F5F8B,color:#1B2230
  classDef raw fill:#F3E5DA,stroke:#A5673A,color:#1B2230
  classDef stg fill:#E4E8ED,stroke:#6E7A89,color:#1B2230
  classDef cur fill:#F4ECD3,stroke:#A9821C,color:#1B2230
  classDef wh fill:#DDEBE3,stroke:#3F6E5A,color:#1B2230
  classDef bad fill:#F6DCDC,stroke:#A33A3A,color:#1B2230
  class YF,TI,SEC,MAN,APP src
  class RPY,RPT,RCA,RSE,RTC raw
  class CAL,PCL,PPX,FLG stg
  class PF,PS,SG,BT cur
  class DIM,FDP,FCU,SUM,META wh
  class Q bad
```

| Node | Location | Produced by | Contract |
|---|---|---|---|
| raw/prices (yfinance, Tiingo) | `s3://lake/raw/prices/source=*/dt=*/` | `ingestion/prices.py`, `ingestion/backfill.py` | [raw.md](contracts/raw.md) |
| raw/corporate_actions | `s3://lake/raw/corporate_actions/source=yfinance/` | `ingestion/corporate_actions.py` | [raw.md](contracts/raw.md) |
| raw/securities, raw/ticker_changes | `s3://lake/raw/securities/source={sec,manual}/`, `raw/ticker_changes/` | `ingestion/securities.py` | [raw.md](contracts/raw.md) |
| processed/calendar | `s3://lake/processed/calendar/` | `spark_jobs/trading_calendar.py` | [staging.md](contracts/staging.md) |
| processed/prices_clean | `s3://lake/processed/prices_clean/variant_id=*/` | `spark_jobs/clean_prices.py` | [staging.md](contracts/staging.md) |
| processed/prices, flags/big_moves | `s3://lake/processed/prices/variant_id=*/`, `processed/flags/big_moves/` | `spark_jobs/adjust_prices.py` | [staging.md](contracts/staging.md) |
| curated pair_funnel, pair_stats, signals, backtest | `s3://lake/curated/<table>/variant_id=*/window=*/` | `spark_jobs/pair_variants.py` (candidates → cointegration → signals → backtest → funnel) | [curated.md](contracts/curated.md) |
| DuckDB dims, facts, summaries | `/opt/warehouse/pairlake.duckdb` | `warehouse/init_db.py`, `load_prices.py`, `load_curated.py`, `refresh_summaries.py` | [warehouse.md](contracts/warehouse.md) |
| meta | PostgreSQL schema `meta` | `dq/meta_log.py`, `dq/impact.py` | [contracts/README.md](contracts/README.md) |
| quarantine | `s3://lake/quarantine/raw/<dataset>/source=*/dt=*/<check>/`, `quarantine/staging/variant_id=*/check=*/` | `dq/runner.py` | [raw.md](contracts/raw.md), [staging.md](contracts/staging.md) |

The six data variants (`config/variants.yml`) branch at staging: the same raw data, cleaned by profile
(`raw` / `splitadj` / `clean`), source (yfinance / Tiingo) and universe (`survivors` / `pit`). Everything downstream
is keyed by `variant_id`, so the same pair can be compared across variants.

## 2. Decision flow: what happens when a check fails

```mermaid
flowchart TD
  C["check runs on a batch<br/>(dq/runner.py apply_checks)"] --> P{passed?}
  P -->|yes| OK["1 row in meta.dq_check_results<br/>passed = true"]
  P -->|no| LOG["1 row per ticker × date range<br/>= one issue (result_id)"]
  LOG --> A{action}
  A -->|block| B["task fails, exit 2<br/>downstream tasks do not run<br/>nothing is written"]
  A -->|quarantine| QU["failed rows → quarantine path<br/>with dq_result_id · reason<br/>removed from the output"]
  A -->|fix| FX["row corrected in place<br/>(dedup · split factor · gap fill · ticker mapping)"]
  A -->|warn| WN["row kept, issue logged"]
  QU & FX & WN --> CONT["job continues"]
  CONT --> PAIRS["pair jobs per variant"]
  PAIRS --> IMP["dq/impact.py: issue's ticker + date range<br/>∩ pair's formation / test window<br/>→ meta.dq_issue_impact"]
  IMP --> VC{"verdict differs<br/>between variants?"}
  VC -->|yes| FLAG["verdict_changed = true<br/>shown on the dashboard"]
  VC -->|no| TRACE["linked, no change"]

  classDef bad fill:#F6DCDC,stroke:#A33A3A,color:#1B2230
  classDef ok fill:#DDEBE3,stroke:#3F6E5A,color:#1B2230
  class B,QU bad
  class OK,FLAG ok
```

A variant with `dq_exclusions: false` (the "problem left in" baselines `yf_raw_survivors`, `yf_splitadj_survivors`)
downgrades its **soft** checks to `warn`, so the same problem is logged in both variants but only handled in one.
That pair of rows is what `dq/impact.py` compares.

## 3. Checks by layer (as logged)

| Layer / dataset | Check | Severity | Action | Where |
|---|---|---|---|---|
| raw prices | `schema_matches` (file copied to quarantine) | critical | block | `dq/raw_checks.py` |
| raw prices | `not_null(ticker, trade_date)`, `positive_price` | critical | quarantine | `dq/raw_checks.py` |
| raw prices | `row_count_gt(0)` | major | block | `dq/raw_checks.py` |
| raw prices | `unique_key` | major / minor | fix / warn | `dq/raw_checks.py` |
| raw prices | `high_low_consistent`, `value_between` | minor | warn | `dq/raw_checks.py` |
| raw prices | `price_jump` | major | warn | `dq/raw_checks.py` |
| raw prices / corporate actions | `failed_tickers_pct < 2 %`, `backfill_failed_tickers_pct` | minor | warn | ingestion |
| raw corporate actions | `split_spot_check` | major | warn | `ingestion/corporate_actions.py` |
| raw securities | `sector_coverage` | major | warn | `ingestion/securities.py` |
| raw securities | `delisted_price_coverage` | minor | warn | `ingestion/securities.py` |
| staging prices_clean | `schema_matches` | critical | block | `clean_prices.py` |
| staging prices_clean | `not_null_key`, `not_null`, `positive_price` | critical | quarantine | `clean_prices.py` |
| staging prices_clean | `unique_key` | major | fix (keep latest `ingested_at`) | `clean_prices.py` |
| staging prices | `missing_days` (gap fill per `gap_policy`) / `missing_days_pct` | major | fix / warn | `adjust_prices.py`, `trading_calendar.py` |
| staging prices | `price_jump` | major | quarantine (clean) / warn (`split_not_adjusted` in raw) | `adjust_prices.py` |
| staging prices | `corporate_action` | major | fix (adjusted profiles) / warn (raw) | `adjust_prices.py` |
| staging prices | `ticker_change` | major | fix (mapping on) / warn | `adjust_prices.py` |
| staging prices | `after_delist` (`pit`) | major | quarantine | `adjust_prices.py` |
| staging prices | `universe_filter` (`survivors`), `security_unknown` | minor | warn | `adjust_prices.py` |
| warehouse facts | `unique_key`, `date_resolved`, `security_resolved`, `sector_resolved` | critical | block | `load_prices.py`, `quality_curated.py` |
| warehouse prices (cross-source) | `source_disagreement` | major | warn | `dq/source_check.py` (#73) |
| curated (pair jobs) | `pair_order`, `funnel_complete`, reject reason ⇔ stage, prices for every cointegrated pair | critical / major | job raises → task fails (block) | `spark_jobs/pair_*.py` |

Inspect them: the dashboard's issue inspector, or

```sql
SELECT dataset_id, check_name, severity, action, count(*) FILTER (WHERE NOT passed) AS issues
FROM meta.dq_check_results GROUP BY ALL ORDER BY dataset_id, check_name;
```

## Presentation reuse

The dataset-lineage diagram is the source for the presentation architecture slide; retain the quarantine and
metadata branches as well as the main data path. Presentation inclusion and GitHub rendering must be checked
separately before closing issue #59.
