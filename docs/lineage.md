# PairLake — Pipeline and Data-Quality Decision Flow

Issue: #59. This diagram follows the approved layer contracts and
shows the intended processing, quality-control, and lineage paths.

## End-to-end pipeline

```mermaid
flowchart TD
    SRC["Sources: yfinance / Tiingo prices, SEC and manual security data"]
    CA["Corporate actions and ticker changes"]
    CALSRC["Trading calendar source"]

    RAWP["Raw: prices by source"]
    RAWS["Raw: securities"]
    RAWA["Raw: corporate actions"]
    RAWT["Raw: ticker changes"]
    CAL["Staging: processed/calendar"]

    RQ{"Raw data-quality checks"}
    RBL["Block invalid batch"]
    RQU["Quarantine: raw"]
    RC["Raw data accepted"]

    CLEAN["Spark: clean_prices"]
    PC["Staging: processed/prices_clean"]
    ADJUST["Spark: adjust_prices"]
    PRICES["Staging: processed/prices by variant"]
    FLAGS["Staging: big-move flags"]
    SQ{"Staging data-quality checks"}
    SBL["Block invalid input"]
    SQU["Quarantine: staging"]
    FIX["Fix or adjust data"]
    WARN["Warn and record issue"]
    READY["Accepted variant prices"]

    FUNNEL["Curated: pair_funnel"]
    STATS["Curated: pair_stats"]
    SIG["Curated: signals"]
    BT["Curated: backtest results"]
    WH["DuckDB: dimensions, facts and summaries"]
    DASH["Dashboard and scenario API"]
    META["PostgreSQL metadata: pipeline runs, DQ results, issue impact"]

    SRC --> RAWP
    SRC --> RAWS
    CA --> RAWA
    CA --> RAWT
    CALSRC --> CAL

    RAWP --> RQ
    RQ -->|"schema failure / empty batch"| RBL
    RQ -->|"null key"| RQU
    RQ -->|"valid rows; warnings logged"| RC
    RC --> CLEAN
    CLEAN --> PC

    PC --> ADJUST
    RAWS --> ADJUST
    RAWA --> ADJUST
    RAWT --> ADJUST
    CAL --> ADJUST

    ADJUST --> SQ
    SQ -->|"invalid schema"| SBL
    SQ -->|"invalid values, jumps, post-delist"| SQU
    SQ -->|"duplicates, applicable corporate actions"| FIX
    SQ -->|"minor issues, gaps, profile-dependent checks"| WARN
    FIX --> PRICES
    WARN --> PRICES
    SQ -->|"passes checks"| PRICES
    ADJUST --> FLAGS
    PRICES --> READY

    READY --> FUNNEL
    FUNNEL -->|"passes screening and cointegration"| STATS
    STATS --> SIG
    SIG --> BT

    FUNNEL --> WH
    STATS --> WH
    SIG --> WH
    BT --> WH
    WH --> DASH

    RQ -.-> META
    SQ -.-> META
    RQU -.-> META
    SQU -.-> META
    FUNNEL -.->|"pair-linked impact"| META
    META -.-> DASH
```

The diagram distinguishes accepted records from blocked batches, quarantined
rows, corrections, and warnings. A warning is not necessarily a row removal.
The arrows depict logical lineage, not a claim that every job runs inside one
process or that all metadata is populated in every environment.

## Dataset paths and contracts

| Dataset / component | Location | Contract |
|---|---|---|
| Raw prices | `raw/prices/source=<source>/` | [Raw](contracts/raw.md) |
| Raw securities, actions and ticker changes | `raw/securities/`, `raw/corporate_actions/`, `raw/ticker_changes/` | [Raw](contracts/raw.md) |
| Trading calendar | `processed/calendar/` | [Staging](contracts/staging.md) |
| Initial cleaned prices | `processed/prices_clean/` | [Staging](contracts/staging.md) |
| Variant-adjusted prices | `processed/prices/` | [Staging](contracts/staging.md) |
| Large-move flags | `processed/flags/big_moves/` | [Staging](contracts/staging.md) |
| Pair funnel and rejection reasons | `curated/pair_funnel/` | [Curated](contracts/curated.md) |
| Cointegrated pair statistics | `curated/pair_stats/` | [Curated](contracts/curated.md) |
| Rolling z-score signals | `curated/signals/` | [Curated](contracts/curated.md) |
| Backtest results | `curated/` backtest output | [Curated](contracts/curated.md) |
| DuckDB facts, dimensions, summaries | Warehouse database | [Warehouse](contracts/warehouse.md) |
| Pipeline and DQ metadata | PostgreSQL `meta.*` | [Warehouse](contracts/warehouse.md) |

## Raw-layer data-quality decisions

| Check | Severity | Action |
|---|---|---|
| `schema_matches` | Critical | Block |
| `not_null(ticker, trade_date)` | Critical | Quarantine |
| `row_count_gt(0)` | Major | Block |
| `failed_tickers_pct < 2%` | Minor | Warn |

Raw quarantine:

` s3://lake/quarantine/raw/<dataset>/source=<source>/dt=YYYY-MM-DD/<check_name>/ `

The raw contract defines the detailed file layout and original-payload
retention requirements.

## Staging data-quality decisions

| Check | Severity | Action |
|---|---|---|
| `schema_matches` | Critical | Block |
| `not_null_key(ticker, trade_date, ingested_at)` | Critical | Quarantine |
| `not_null(ticker, trade_date, open, high, low, close, volume)` | Critical | Quarantine |
| `positive_price` | Critical | Quarantine |
| `unique_key(variant_id, ticker, trade_date)` | Major | Fix: retain latest ingestion |
| `high_low_consistent` | Minor | Warn |
| `price_jump` | Major | Quarantine or warn, according to profile |
| `corporate_action` | Major | Fix for adjusted profiles; warn for raw |
| `missing_days_pct` | Major | Warn and fill according to gap policy |
| `after_delist` (PIT variants) | Major | Quarantine |

Additional universe decisions:
- `universe_filter`: survivors-only variants exclude delisted securities;
  exclusion is logged as **minor / warn**, not quarantined.
- `security_unknown`: unmatched security metadata is logged as
  **minor / warn**; the ticker remains eligible.

Staging quarantine:

` s3://lake/quarantine/staging/variant_id=<variant_id>/check=<check_name>/dt=YYYY-MM-DD/part-*.parquet `

The `dt` partition corresponds to the quarantined row's trade date.
See the [staging contract](contracts/staging.md) for profile-specific
behavior, ticker mapping, and gap handling.

## Gold-layer pair decisions

The curated pair pipeline evaluates same-sector pairs, correlation,
Engle-Granger cointegration, and trading signals. Each candidate gets
a `pair_funnel` record containing its stage and rejection reason,
including candidates that never reach backtesting.

Pair statistics use log-adjusted prices and a fitted hedge ratio.
Signals contain rolling spread statistics and z-scores. Backtests
evaluate parameter configurations and are loaded into the warehouse
for comparison across variants.

See [curated contract](contracts/curated.md).

## Metadata, impact tracking and limits

The [warehouse contract](contracts/warehouse.md) defines:
- `meta.pipeline_runs`: execution metadata.
- `meta.dq_check_results`: severity, action, affected rows and optional
  quarantine path for checks.
- `meta.dq_issue_impact`: links DQ issues to affected pairs.
- DuckDB pair facts and comparison summaries consumed by the dashboard.

The restored team snapshot used for scenario validation did not
establish the presence of original PostgreSQL DQ-history records.
Therefore, this document describes the specified system lineage,
not independent verification of those original metadata records.

## Presentation reuse

Use the **End-to-end pipeline** Mermaid diagram as the source for
the presentation's architecture and decision-flow slide. The slide
should preserve both the main data path and the DQ quarantine /
metadata branches.

Presentation inclusion and GitHub rendering must be checked
separately before closing issue #59.
