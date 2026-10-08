# PairLake

**A data platform that shows how bad market data leads to bad trading conclusions — and catches it automatically.** Course project 2026-694.

> Plain-language map of the project: what the platform does, how data flows, which scenarios prove its value, and who owns what.
> The board tables at the bottom are generated from `pairlake_issues.py` — change the spec there, then run `python3 pairlake_issues.py --map`.

## In one sentence

Every day, pull stock prices from two free sources → land them in **MinIO** → clean them with **Spark** under several **data variants** (raw vs. split-adjusted, with vs. without gap handling, survivors-only vs. point-in-time, yfinance vs. Stooq) → screen and backtest pairs on every variant → record **which data issues changed which conclusions** in **PostgreSQL** → show it in a **Streamlit** app. **Airflow** runs it, **DuckDB** serves it, **Docker** makes it one command.

## Why this is more than a notebook

A notebook gives you one backtest on one version of the data. PairLake answers the questions a notebook can't:

- **What was wrong with the data?** Every check, its severity, and the action taken (block / quarantine / fix / warn) is logged.
- **Which conclusions did it touch?** `meta.dq_issue_impact` links each data issue to the pairs it affected.
- **Would the answer change if the data were cleaner, or came from elsewhere?** Every result is stored per data variant, so before/after is a query, not a re-run.
- **Is it repeatable?** Faults can be injected on purpose (`dq/inject.py`) and the pipeline's response is visible in one DAG run.

Price charts and returns are supporting views only. The headline is the scenarios below.

## Platform-value scenarios

Every scenario follows the same arc: **bad data → detection → automatic handling → changed conclusion**, shown before/after.

| Scenario | Data problem | What the platform does | Before/after shown | Owner |
|---|---|---|---|---|
| Notebook prototype | All of the below, quickly | Finds workflow problems before contracts are frozen | Raw vs. adjusted for a handful of pairs | All |
| Stock split | NVDA 10:1 (2024-06-10) shows a fake −90% day | `price_jump` check → match to split table → auto-adjust; unexplained jumps quarantined | Unadjusted vs. adjusted variant | B |
| Source disagreement | yfinance and Stooq differ on days and prices | Cross-source reconciliation check | yfinance vs. Stooq variant | B |
| Missing days / corrupted data | Dropped trading days, a ×100 price, a corrupt file | Calendar gap check, schema check, quarantine, DAG routing by severity | Checks off vs. checks on vs. clean baseline | A |
| Ticker change | FB → META splits one company into two short histories | SCD2 `dim_security` stitches one continuous security | Mapping off vs. on | C |
| Survivorship bias | Delisted stocks missing from today's ticker list | Point-in-time universe incl. delisted tickers | Survivors-only vs. point-in-time | D |
| **Headline** | A pair that looks profitable on raw data | All of the above, applied one fix at a time | Raw verdict → final verdict, with the responsible check at each step | D |

## Architecture

```mermaid
flowchart LR
  SRC["<b>SOURCES</b><br/>yfinance · Stooq · SEC<br/>splits · delisted"]
  RAW["<b>RAW · Bronze</b><br/>MinIO<br/>as received, per source"]
  STG["<b>STAGING · Silver</b><br/>Spark cleaning<br/>one output per variant"]
  GOLD["<b>CURATED · Gold</b><br/>pair funnel · signals<br/>backtest per variant"]
  WH["<b>WAREHOUSE</b><br/>DuckDB star schema<br/>dim_variant"]
  APP["<b>APP</b><br/>issue inspector · audit trail<br/>before/after compare"]
  Q["<b>QUARANTINE</b><br/>MinIO<br/>rows removed + reason"]
  META["<b>META · PostgreSQL</b><br/>runs · checks · actions<br/>issue → pair impact"]
  SRC --> RAW --> STG --> GOLD --> WH --> APP
  RAW -. failed rows .-> Q
  STG -. failed rows .-> Q
  RAW -. checks .-> META
  STG -. checks .-> META
  GOLD -. impact .-> META
  META --> APP

  classDef src fill:#DCE8F2,stroke:#1F5F8B,stroke-width:2px,color:#1B2230
  classDef br fill:#F3E5DA,stroke:#A5673A,stroke-width:2px,color:#1B2230
  classDef si fill:#E4E8ED,stroke:#6E7A89,stroke-width:2px,color:#1B2230
  classDef wh fill:#DDEBE3,stroke:#3F6E5A,stroke-width:2px,color:#1B2230
  classDef go fill:#F4ECD3,stroke:#A9821C,stroke-width:2px,color:#1B2230
  classDef bad fill:#F6DCDC,stroke:#A33A3A,stroke-width:2px,color:#1B2230
  class SRC,APP src
  class RAW br
  class STG si
  class WH,META wh
  class GOLD go
  class Q bad
  linkStyle default stroke:#8B95A5,stroke-width:2px
```

### Data variants

A variant = **source × cleaning profile × universe mode**, defined in `config/variants.yml` and registered in `meta.data_variants`. Every staging, curated and warehouse table carries `variant_id`.

| Variant (example) | Source | Split adjust | Gap policy | Ticker mapping | Universe |
|---|---|---|---|---|---|
| `yf_raw_survivors` | yfinance | off | none | off | survivors only |
| `yf_splitadj_survivors` | yfinance | on | none | off | survivors only |
| `yf_clean_survivors` | yfinance | on | chosen policy | on | survivors only |
| `yf_clean_pit` | yfinance | on | chosen policy | on | point-in-time incl. delisted |
| `stooq_clean_survivors` | Stooq | on | chosen policy | on | survivors only |

### Data-quality checks: severity and action

| Action | Meaning | Example |
|---|---|---|
| `block` | Stop downstream tasks | Schema mismatch, corrupt file |
| `quarantine` | Move failed rows to `s3://lake/quarantine/`, continue | Non-positive price, unexplained ×100 jump |
| `fix` | Apply a known correction, log it | Split matched to the split table |
| `warn` | Log only | Small cross-source price difference |

### Three stores, three jobs

| Store | Type | Holds |
|---|---|---|
| **MinIO** | S3-compatible object store | Raw, staging, curated and quarantine Parquet; Spark reads/writes via S3A |
| **PostgreSQL** | Row-store database | Run log, DQ results with actions, variant registry, issue → pair impact, Airflow metadata; row-store side of benchmarks |
| **DuckDB** | Embedded column-store warehouse | Star schema incl. `dim_variant`, pair funnel/signals/backtests, dashboard summary tables |

## What the DAG does

| # | Step | What happens |
|---|---|---|
| 1 | **Trigger** | Daily after market close; `pairlake_variants` DAG fans out one run per variant on demand |
| 2 | **Extract** | Prices from both sources land in MinIO raw |
| 3 | **Check raw** | Schema, nulls, price range, calendar gaps → action by severity, logged to PostgreSQL |
| 4 | **Clean** | Spark: types, dedup, quarantine, split adjustment and returns per variant |
| 5 | **Check staging** | Price-jump, gap and cross-source checks |
| 6 | **Load** | Idempotent load into DuckDB; SCD2 for securities |
| 7 | **Pairs** | Screening (weekly), signals + backtest (daily), pair funnel with reject reasons |
| 8 | **Impact** | Link every DQ issue to affected pairs and verdict changes |
| 9 | **Publish** | Load curated tables, refresh dashboard summary tables |

## Dashboard pages

| Page | Question it answers | Owner |
|---|---|---|
| Pipeline run & issue inspector | What went wrong in the data, where was it caught, what did the pipeline do? | A |
| Pair audit trail | Why was this pair accepted or rejected, and which data issues touched it? | D |
| Before/after comparison | How do conclusions change between two data variants? (one preset per scenario) | D |

## Benchmarks (kept, secondary)

Row vs. column store, partition pruning, Spark skew (P1); PostgreSQL indexes, broadcast vs. shuffle join, DuckDB vs. Spark window functions (P2). They cover the storage/performance side of the course and go after the scenarios in the report and presentation.

## Hand-offs

- **All → C:** prototype findings (#66) feed the contracts before they are frozen.
- **C → B:** raw + staging contracts and the variant registry → B writes one staging output per variant.
- **C → D:** curated + warehouse contracts → D builds pair logic on mock data before real data arrives.
- **B → C:** split-adjusted staging data → C loads `fact_daily_price`.
- **D → C:** pair funnel → C builds the issue → pair impact table.
- **A → A/D:** DAG v1 → DAG v2 with pairs, impact and the variants DAG.
- **C → A, D:** meta tables + impact → issue inspector, audit trail and comparison pages.
- **A, B, C, D → D:** every scenario result → headline scenario and the demo.

<!-- BOARD:START -->
<!-- generated by `python3 pairlake_issues.py --map` — edit the spec, not this block -->

## Owners

| Owner | Role | Sub-issues | Count |
|---|---|---|---|
| **A** | Platform & orchestration — Docker, Airflow, failure handling, run/issue inspector | [#12](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/12) [#13](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/13) [#14](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/14) [#15](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/15) [#16](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/16) [#17](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/17) [#35](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/35) [#36](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/36) [#38](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/38) [#45](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/45) [#48](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/48) [#51](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/51) [#58](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/58) [#74](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/74) [#60](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/60) | 15 |
| **B** | Ingestion & Spark — sources, raw, staging, split/gap detection | [#18](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/18) [#26](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/26) [#27](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/27) [#28](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/28) [#29](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/29) [#30](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/30) [#31](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/31) [#37](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/37) [#50](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/50) [#52](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/52) [#54](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/54) [#55](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/55) [#56](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/56) [#72](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/72) [#73](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/73) | 15 |
| **C** | Contracts, metadata & warehouse — contracts, variants, DQ framework, impact, DuckDB | [#19](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/19) [#20](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/20) [#21](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/21) [#22](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/22) [#23](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/23) [#24](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/24) [#25](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/25) [#67](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/67) [#32](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/32) [#33](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/33) [#34](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/34) [#69](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/69) [#44](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/44) [#49](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/49) [#75](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/75) | 15 |
| **D** | Pairs, scenarios & app — pair logic, variant runs, comparison + audit pages | [#39](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/39) [#40](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/40) [#41](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/41) [#42](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/42) [#43](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/43) [#68](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/68) [#46](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/46) [#47](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/47) [#70](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/70) [#53](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/53) [#57](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/57) [#76](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/76) [#59](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/59) | 13 |
| **all** | Whole team | [#66](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/66) [#71](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/71) [#61](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/61) [#62](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/62) | 4 |

## Timeline by owner

| | Phase 1: Foundation & Prototype | Phase 2: Raw & Staging | Phase 3: End-to-End Pipeline | Phase 4: Pairs, Variants & Signals | Phase 5: Scenarios & Benchmarks | Phase 6: Delivery |
|---|---|---|---|---|---|---|
| **A** | [#12](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/12) Repo structure and PR conventions `P0`<br>[#13](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/13) docker-compose base (PostgreSQL + MinIO) `P0`<br>[#14](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/14) Airflow + PySpark image with MinIO (S3A) access `P0`<br>[#15](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/15) DuckDB volume + Streamlit service `P1`<br>[#16](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/16) Teammate environment bootstrap `P0`<br>[#17](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/17) Verify end-to-end connectivity `P0` |  | [#35](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/35) Daily DAG v1 (extract → clean → load) `P0`<br>[#36](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/36) Idempotency + backfill test `P0` | [#38](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/38) Failure handling + silent bad-data tests `P1`<br>[#45](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/45) DAG v2 with pair, impact + variant tasks `P0` | [#48](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/48) Pipeline run & issue inspector page `P0`<br>[#51](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/51) PostgreSQL indexes with EXPLAIN ANALYZE `P2`<br>[#58](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/58) Resource config per experiment `P1`<br>[#74](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/74) Missing days and corrupted data → pipeline response `P0` | [#60](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/60) README + one-command demo `P0` |
| **B** | [#18](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/18) Data source survey `P0` | [#26](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/26) Daily price ingestion to MinIO (two sources) `P0`<br>[#27](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/27) Security master (tickers, sectors, delisted) `P0`<br>[#28](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/28) Splits and dividends `P0`<br>[#29](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/29) Cleaning job (types + dedup + quarantine) `P0`<br>[#30](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/30) Split adjustment + daily returns (per variant) `P0`<br>[#31](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/31) Trading calendar + gap checks `P0` | [#37](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/37) Full-universe historical backfill `P0` |  | [#50](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/50) Partition pruning + sort-based skipping `P1`<br>[#52](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/52) Spark data skew (salting / repartition) `P1`<br>[#54](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/54) Split detection report `P1`<br>[#55](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/55) Gap distribution + fill policy `P1`<br>[#56](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/56) Broadcast vs. shuffle join `P2`<br>[#72](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/72) Stock split — unadjusted vs. adjusted prices `P0`<br>[#73](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/73) Data source disagreement (yfinance vs. Stooq) `P0` |  |
| **C** | [#19](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/19) Development vs. full universe `P0`<br>[#20](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/20) Raw layer contract `P0`<br>[#21](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/21) Staging layer contract `P0`<br>[#22](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/22) Curated layer contract `P0`<br>[#23](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/23) Warehouse contract (star schema) `P0` | [#24](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/24) PostgreSQL meta schema + logging helper `P0`<br>[#25](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/25) DQ check framework v1 (severity + automatic action) `P0`<br>[#67](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/67) Data variant registry + variant config `P0`<br>[#32](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/32) DuckDB DDL `P0` | [#33](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/33) Idempotent load of fact_daily_price `P0`<br>[#34](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/34) SCD Type 2 for dim_security + ticker continuity `P1` | [#69](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/69) Issue → affected pairs impact table `P0`<br>[#44](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/44) Load pair stats, funnel, signals, backtest `P0` | [#49](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/49) Row store vs. column store `P1`<br>[#75](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/75) Ticker change (FB → META) `P0` |  |
| **D** |  |  |  | [#39](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/39) Pair generation + correlation filter `P0`<br>[#40](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/40) Cointegration test (Engle-Granger) `P0`<br>[#41](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/41) Pair-count funnel per variant `P1`<br>[#42](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/42) Rolling z-score + signals `P0`<br>[#43](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/43) Backtest with parameter grid `P0`<br>[#68](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/68) Run screening + backtest for every data variant `P0`<br>[#46](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/46) Summary tables refreshed by DAG `P0`<br>[#47](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/47) Pair audit trail page `P0` | [#70](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/70) Before/after variant comparison page `P0`<br>[#53](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/53) Survivorship bias (survivors-only vs. point-in-time universe) `P0`<br>[#57](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/57) Rolling stats — DuckDB SQL vs. Spark `P2`<br>[#76](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/76) Pair that looks profitable before cleaning but fails after `P0` | [#59](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/59) Pipeline + decision-flow diagram `P0` |
| **all** | [#66](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/66) Notebook prototype — one pair, before vs. after cleaning `P0` | [#71](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/71) Demo storyline + visual plan `P0` |  |  |  | [#61](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/61) Final report `P0`<br>[#62](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/62) Presentation + demo rehearsal `P0` |

## Epics

### [#1](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/1) Infra: Local Docker environment `P0`

One docker-compose stack (PostgreSQL, MinIO, Airflow, PySpark, DuckDB, Streamlit) that runs identically on all four laptops. Zero cost, no cloud accounts.

| Sub-issue | Title | Owner | Priority |
|---|---|---|---|
| [#12](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/12) | Infra: Repo structure and PR conventions | A | P0 |
| [#13](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/13) | Infra: docker-compose base (PostgreSQL + MinIO) | A | P0 |
| [#14](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/14) | Infra: Airflow + PySpark image with MinIO (S3A) access | A | P0 |
| [#15](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/15) | Infra: DuckDB volume + Streamlit service | A | P1 |
| [#16](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/16) | Infra: Teammate environment bootstrap | A | P0 |
| [#17](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/17) | Infra: Verify end-to-end connectivity | A | P0 |

### [#2](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/2) Docs: Data sources & layer contracts `P0`

Choose data sources and freeze the schema at every handoff (raw → staging → curated → warehouse) in `docs/contracts/`. Every layer carries `variant_id` and `run_id` so any result can be compared across data variants.

| Sub-issue | Title | Owner | Priority |
|---|---|---|---|
| [#18](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/18) | Docs: Data source survey | B | P0 |
| [#19](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/19) | Docs: Development vs. full universe | C | P0 |
| [#20](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/20) | Docs: Raw layer contract | C | P0 |
| [#21](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/21) | Docs: Staging layer contract | C | P0 |
| [#22](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/22) | Docs: Curated layer contract | C | P0 |
| [#23](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/23) | Docs: Warehouse contract (star schema) | C | P0 |

### [#3](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/3) Ingest: Raw layer (Bronze) `P0`

Pull prices (two sources), securities incl. delisted, and corporate actions from free sources into MinIO `s3://lake/raw/`, unchanged, partitioned by source and date.

| Sub-issue | Title | Owner | Priority |
|---|---|---|---|
| [#26](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/26) | Ingest: Daily price ingestion to MinIO (two sources) | B | P0 |
| [#27](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/27) | Ingest: Security master (tickers, sectors, delisted) | B | P0 |
| [#28](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/28) | Ingest: Splits and dividends | B | P0 |
| [#37](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/37) | Ingest: Full-universe historical backfill | B | P0 |

### [#4](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/4) Quality: Metadata, data-quality framework & impact tracking `P0`

PostgreSQL `meta` schema plus a reusable check framework used by every layer. Each check has a severity and an automatic action (block / quarantine / fix / warn), and every detected issue is linked to the pairs it affects.

| Sub-issue | Title | Owner | Priority |
|---|---|---|---|
| [#24](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/24) | Quality: PostgreSQL meta schema + logging helper | C | P0 |
| [#25](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/25) | Quality: DQ check framework v1 (severity + automatic action) | C | P0 |
| [#67](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/67) | Quality: Data variant registry + variant config | C | P0 |
| [#31](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/31) | Quality: Trading calendar + gap checks | B | P0 |
| [#69](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/69) | Quality: Issue → affected pairs impact table | C | P0 |
| [#54](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/54) | Quality: Split detection report | B | P1 |
| [#55](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/55) | Quality: Gap distribution + fill policy | B | P1 |

### [#5](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/5) Spark: Staging layer (Silver) `P0`

Typed, deduplicated, split-adjusted prices with daily returns in `s3://lake/processed/`, written once per data variant.

| Sub-issue | Title | Owner | Priority |
|---|---|---|---|
| [#29](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/29) | Spark: Cleaning job (types + dedup + quarantine) | B | P0 |
| [#30](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/30) | Spark: Split adjustment + daily returns (per variant) | B | P0 |

### [#6](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/6) Warehouse: DuckDB star schema `P0`

Star schema in DuckDB loaded idempotently from curated Parquet, with `dim_variant` so every fact can be sliced by data variant.

| Sub-issue | Title | Owner | Priority |
|---|---|---|---|
| [#32](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/32) | Warehouse: DuckDB DDL | C | P0 |
| [#33](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/33) | Warehouse: Idempotent load of fact_daily_price | C | P0 |
| [#34](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/34) | Warehouse: SCD Type 2 for dim_security + ticker continuity | C | P1 |
| [#44](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/44) | Warehouse: Load pair stats, funnel, signals, backtest | C | P0 |

### [#7](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/7) Orchestration: Airflow daily DAG `P0`

One daily DAG that runs every stage, routes DQ results by severity, logs row counts, retries failures, supports backfill, and can re-run the pipeline for a chosen data variant.

| Sub-issue | Title | Owner | Priority |
|---|---|---|---|
| [#35](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/35) | Orchestration: Daily DAG v1 (extract → clean → load) | A | P0 |
| [#36](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/36) | Orchestration: Idempotency + backfill test | A | P0 |
| [#38](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/38) | Orchestration: Failure handling + silent bad-data tests | A | P1 |
| [#45](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/45) | Orchestration: DAG v2 with pair, impact + variant tasks | A | P0 |

### [#8](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/8) Pairs: Screening, signals & backtest (Gold) `P0`

Screen same-sector pairs, test cointegration, generate z-score signals and backtest them in PySpark — once per data variant, recording why each pair was accepted or rejected.

| Sub-issue | Title | Owner | Priority |
|---|---|---|---|
| [#39](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/39) | Pairs: Pair generation + correlation filter | D | P0 |
| [#40](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/40) | Pairs: Cointegration test (Engle-Granger) | D | P0 |
| [#41](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/41) | Pairs: Pair-count funnel per variant | D | P1 |
| [#42](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/42) | Pairs: Rolling z-score + signals | D | P0 |
| [#43](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/43) | Pairs: Backtest with parameter grid | D | P0 |
| [#68](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/68) | Pairs: Run screening + backtest for every data variant | D | P0 |

### [#9](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/9) Dashboard: Platform-value app (issues, audit trail, before/after) `P0`

A Streamlit app that shows what a notebook cannot: which data issues the pipeline found, what it did about them, and how each one changed the conclusions. Price/return charts are supporting views only.

| Sub-issue | Title | Owner | Priority |
|---|---|---|---|
| [#46](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/46) | Dashboard: Summary tables refreshed by DAG | D | P0 |
| [#47](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/47) | Dashboard: Pair audit trail page | D | P0 |
| [#48](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/48) | Dashboard: Pipeline run & issue inspector page | A | P0 |
| [#70](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/70) | Dashboard: Before/after variant comparison page | D | P0 |

### [#10](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/10) Benchmark: Performance experiments `P1`

Storage, SQL and Spark performance evidence for the data-management side of the course (A3 table). Kept in scope but secondary to the scenarios.

| Sub-issue | Title | Owner | Priority |
|---|---|---|---|
| [#49](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/49) | Benchmark: Row store vs. column store | C | P1 |
| [#50](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/50) | Benchmark: Partition pruning + sort-based skipping | B | P1 |
| [#51](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/51) | Benchmark: PostgreSQL indexes with EXPLAIN ANALYZE | A | P2 |
| [#52](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/52) | Benchmark: Spark data skew (salting / repartition) | B | P1 |
| [#56](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/56) | Benchmark: Broadcast vs. shuffle join | B | P2 |
| [#57](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/57) | Benchmark: Rolling stats — DuckDB SQL vs. Spark | D | P2 |
| [#58](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/58) | Benchmark: Resource config per experiment | A | P1 |

### [#11](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/11) Delivery: Report, README & demo `P0`

Final report, reproducible demo and presentation, built around the scenarios: bad data → detection → handling → changed conclusion.

| Sub-issue | Title | Owner | Priority |
|---|---|---|---|
| [#59](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/59) | Delivery: Pipeline + decision-flow diagram | D | P0 |
| [#60](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/60) | Delivery: README + one-command demo | A | P0 |
| [#61](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/61) | Delivery: Final report | all | P0 |
| [#62](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/62) | Delivery: Presentation + demo rehearsal | all | P0 |

### [#65](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/65) Scenarios: Bad data → bad conclusions (platform value) `P0`

Show the value of the platform, not of the strategy. Each scenario follows the same arc: a real or injected data problem → the pipeline detects it → handles it automatically → the conclusion changes, shown before/after. Covers stock splits, missing days / corrupted data, ticker changes, source disagreement, survivorship bias, and the headline case: a pair that looks profitable before cleaning and fails after.

| Sub-issue | Title | Owner | Priority |
|---|---|---|---|
| [#66](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/66) | Scenario: Notebook prototype — one pair, before vs. after cleaning | all | P0 |
| [#53](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/53) | Scenario: Survivorship bias (survivors-only vs. point-in-time universe) | D | P0 |
| [#71](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/71) | Scenario: Demo storyline + visual plan | all | P0 |
| [#72](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/72) | Scenario: Stock split — unadjusted vs. adjusted prices | B | P0 |
| [#73](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/73) | Scenario: Data source disagreement (yfinance vs. Stooq) | B | P0 |
| [#74](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/74) | Scenario: Missing days and corrupted data → pipeline response | A | P0 |
| [#75](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/75) | Scenario: Ticker change (FB → META) | C | P0 |
| [#76](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/76) | Scenario: Pair that looks profitable before cleaning but fails after | D | P0 |

<!-- BOARD:END -->
