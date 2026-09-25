# PairLake

**A daily pairs-trading data lake** — course project 2026-694

> A plain-language map of the project backlog: what each part does, how data flows, and who owns what.
> Sub-issue titles come from the project board. Owners (A–D) and phase order are a **proposal** for the team to confirm.

## In one sentence

Every day, pull daily stock prices → land them in **MinIO** and clean them with **Spark** (Raw → Staging) → model them in a **DuckDB** star schema → find pairs of stocks that move together, generate signals and backtest them → show everything in a **Streamlit** app. **Airflow** runs it daily, **PostgreSQL** logs every run and data-quality result, and **Docker** makes it one command to start.

**Pairs trading in 30 seconds:** two stocks that usually move together have a price spread that swings around its average. When the spread's z-score goes beyond ±2, bet it comes back: buy the cheap one, sell the expensive one, close near 0.

| Epics | Sub-issues | People | Done |
|---|---|---|---|
| 11 | 51 | 4 | 0% |

## Architecture

**Data path** (left to right):

```mermaid
flowchart LR
  SRC["<b>SOURCE</b><br/>Market data vendor"]
  RAW["<b>RAW · Bronze</b><br/>MinIO<br/>stored as received"]
  STG["<b>STAGING · Silver</b><br/>Spark cleaning<br/>split-adjusted"]
  WH["<b>WAREHOUSE</b><br/>DuckDB<br/>star schema"]
  GOLD["<b>CURATED · Gold</b><br/>Pairs & signals<br/>backtest"]
  APP["<b>APP</b><br/>Streamlit"]
  SRC --> RAW --> STG --> WH --> GOLD --> APP

  classDef src fill:#DCE8F2,stroke:#1F5F8B,stroke-width:2px,color:#1B2230
  classDef br fill:#F3E5DA,stroke:#A5673A,stroke-width:2px,color:#1B2230
  classDef si fill:#E4E8ED,stroke:#6E7A89,stroke-width:2px,color:#1B2230
  classDef wh fill:#DDEBE3,stroke:#3F6E5A,stroke-width:2px,color:#1B2230
  classDef go fill:#F4ECD3,stroke:#A9821C,stroke-width:2px,color:#1B2230
  class SRC,APP src
  class RAW br
  class STG si
  class WH wh
  class GOLD go
  linkStyle default stroke:#8B95A5,stroke-width:2px
```

| Layer | What it does | Sub-issues |
|---|---|---|
| **Source** | Market data vendor: daily prices, tickers (incl. delisted), splits & dividends | [#18](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/18) [#19](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/19) [#27](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/27) [#28](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/28) |
| **Raw · Bronze** | Stores source data exactly as received in MinIO | [#26](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/26) [#37](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/37) |
| **Staging · Silver** | Spark: types, dedup, split adjustment, daily returns | [#29](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/29) [#30](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/30) |
| **Warehouse** | DuckDB star schema: `fact_daily_price`, `dim_security` (SCD2) | [#32](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/32) [#33](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/33) [#34](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/34) |
| **Curated · Gold** | Pairs, cointegration, rolling z-score, signals, backtest | [#39](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/39)–[#44](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/44) |
| **App** | Streamlit: pair explorer, data-quality monitor | [#46](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/46) [#47](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/47) [#48](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/48) |

**Runs across every layer**

| Component | Role | Epic |
|---|---|---|
| **Airflow daily DAG** | The conductor: runs each step in order every day, retries, backfills past dates | [#7](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/7) |
| **Metadata & data quality (PostgreSQL)** | The inspector: logs every run, blocks bad data between layers | [#4](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/4) |

**Foundation & outputs**

| Component | Role | Epic |
|---|---|---|
| **Docker environment** | One command starts everything | [#1](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/1) |
| **Layer contracts** | Fixed schemas so four people can work in parallel | [#2](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/2) |
| **Benchmarks** | 8 experiments on storage, Spark and SQL | [#10](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/10) |
| **Delivery** | Lineage diagram, README, report, demo | [#11](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/11) |

### Three stores, three jobs

| Store | Type | Holds | Issues |
|---|---|---|---|
| **MinIO** | S3-compatible object store | Raw and Staging Parquet files; Spark reads/writes via S3A | [#13](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/13) [#14](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/14) [#26](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/26) [#29](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/29) [#30](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/30) |
| **PostgreSQL** | Row-store database | Run logs, data-quality results, Airflow metadata; row-store side of benchmarks | [#13](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/13) [#24](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/24) [#25](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/25) [#49](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/49) [#51](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/51) |
| **DuckDB** | Embedded column-store warehouse | Star schema, pair stats/signals/backtests, dashboard summary tables | [#15](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/15) [#32](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/32) [#33](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/33) [#34](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/34) [#44](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/44) [#46](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/46) |

## What the daily DAG does

DAG v1 covers steps 1–5; DAG v2 adds 6–7. A failed quality check stops everything downstream.

| # | Step | What happens | Issues |
|---|---|---|---|
| 1 | **Trigger** | Scheduled run after market close | [#35](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/35) |
| 2 | **Extract** | Daily prices land in MinIO Raw | [#26](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/26) |
| 3 | **Check** | DQ checks + calendar gaps, logged to PostgreSQL | [#25](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/25) [#31](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/31) [#24](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/24) |
| 4 | **Clean** | Spark: types, dedup, split adjustment, returns | [#29](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/29) [#30](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/30) |
| 5 | **Load** | Idempotent load into DuckDB; SCD2 for securities | [#33](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/33) [#34](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/34) |
| 6 | **Signals** | Rolling z-score and entry/exit signals | [#42](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/42) [#45](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/45) |
| 7 | **Publish** | Write results back, refresh dashboard tables | [#44](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/44) [#46](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/46) |

## Team of 4 — who does what

Each person owns one stretch of the pipeline end to end, plus the benchmarks that test that stretch. The final report and presentation are shared.

| Person | Role | Scope | Sub-issues |
|---|---|---|---|
| **A** | Platform & orchestration | Makes the whole stack run on everyone's laptop and runs it every day: Docker, Airflow DAG, failure handling, README demo. | 12 |
| **B** | Ingestion & Spark | Gets prices, security master and corporate actions into MinIO, cleans them with Spark, and owns the calendar, gap and split checks. | 12 |
| **C** | Contracts, metadata & warehouse | Writes the layer contracts everyone codes against, builds the PostgreSQL metadata and DQ framework, and models the DuckDB star schema. | 13 |
| **D** | Pairs strategy & dashboard | Turns clean prices into pairs, signals and backtests, extends the DAG with those tasks, and builds the Streamlit app. | 12 |
| **All** | Delivery | Final report + presentation | 2 |

### Hand-offs

- **A → All:** #16 bootstrap and #17 connectivity check done → everyone codes against the same stack.
- **C → B:** #20 Raw and #21 Staging contracts → B knows which columns and partitions to write.
- **C → D:** #22 Curated and #23 warehouse contracts → D builds pair logic on mock data before real data arrives.
- **B → C:** #30 split-adjusted Staging data → C loads it into fact_daily_price (#33).
- **A → D:** #35 DAG v1 → D extends it into DAG v2 with pair and signal tasks (#45).
- **C → D:** #24/#25 metadata and DQ tables → D's data-quality monitoring page (#48).

## Timeline by person

| | 0 · Foundation | 1 · Data in (dev universe) | 2 · Warehouse + DAG v1 | 3 · Strategy + app (DAG v2) | 4 · Full universe + benchmarks | 5 · Delivery |
|---|---|---|---|---|---|---|
| **A** · Platform & orchestration | [#12](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/12) Repo structure and PR conventions<br>[#13](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/13) docker-compose base (PostgreSQL + MinIO)<br>[#14](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/14) Airflow + PySpark image with MinIO (S3A) access<br>[#15](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/15) DuckDB volume + Streamlit service<br>[#16](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/16) Teammate environment bootstrap<br>[#17](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/17) Verify end-to-end connectivity |  | [#35](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/35) Daily DAG v1 (extract → clean → load)<br>[#36](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/36) Idempotency + backfill test<br>[#38](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/38) Failure handling tests |  | [#51](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/51) PostgreSQL indexes with EXPLAIN ANALYZE<br>[#58](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/58) Resource config per experiment | [#60](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/60) README + one-command demo |
| **B** · Ingestion & Spark |  | [#26](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/26) Daily price ingestion to MinIO<br>[#27](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/27) Security master (tickers, sectors, delisted)<br>[#28](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/28) Splits and dividends<br>[#29](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/29) Cleaning job (types + dedup)<br>[#30](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/30) Split adjustment + daily returns<br>[#31](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/31) Trading calendar + gap checks |  |  | [#37](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/37) Full-universe historical backfill<br>[#54](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/54) Split detection report<br>[#55](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/55) Gap distribution + fill policy<br>[#50](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/50) Partition pruning + sort-based skipping<br>[#52](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/52) Spark data skew (salting / repartition)<br>[#56](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/56) Broadcast vs. shuffle join |  |
| **C** · Contracts, metadata & warehouse | [#18](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/18) Data source survey<br>[#19](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/19) Development vs. full universe<br>[#20](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/20) Raw layer contract<br>[#21](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/21) Staging layer contract<br>[#22](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/22) Curated layer contract<br>[#23](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/23) Warehouse contract (star schema)<br>[#24](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/24) PostgreSQL meta schema + logging helper | [#25](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/25) DQ check framework v1 | [#32](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/32) DuckDB DDL<br>[#33](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/33) Idempotent load of fact_daily_price<br>[#34](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/34) SCD Type 2 for dim_security |  | [#49](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/49) Row store vs. column store | [#59](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/59) Data lineage diagram |
| **D** · Pairs strategy & dashboard |  |  | [#39](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/39) Pair generation + correlation filter<br>[#40](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/40) Cointegration test (Engle-Granger)<br>[#41](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/41) Pair-count funnel | [#42](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/42) Rolling z-score + signals<br>[#43](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/43) Backtest with parameter grid<br>[#44](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/44) Load pair stats, signals, backtest<br>[#45](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/45) DAG v2 with pair + signal tasks<br>[#46](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/46) Summary tables refreshed by DAG<br>[#47](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/47) Pair explorer page<br>[#48](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/48) Data-quality monitoring page | [#53](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/53) Survivorship bias<br>[#57](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/57) Rolling stats — DuckDB SQL vs. Spark |  |
| **All** |  |  |  |  |  | [#61](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/61) Final report<br>[#62](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/62) Presentation + demo rehearsal |

D prototypes the pair logic on the small dev universe (phase 2) while the warehouse is still being built.

## The 11 epics

### [#1](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/1) Infra: Local Docker environment

One command brings up the whole stack on any teammate's laptop, so everyone runs the same versions.

| Sub-issue | Title | Owner |
|---|---|---|
| [#12](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/12) | Repo structure and PR conventions | A |
| [#13](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/13) | docker-compose base (PostgreSQL + MinIO) | A |
| [#14](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/14) | Airflow + PySpark image with MinIO (S3A) access | A |
| [#15](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/15) | DuckDB volume + Streamlit service | A |
| [#16](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/16) | Teammate environment bootstrap | A |
| [#17](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/17) | Verify end-to-end connectivity | A |

### [#2](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/2) Docs: Data sources & layer contracts

Picks the data vendor and ticker universe, and fixes the schema of every layer. This is the interface that lets four people work in parallel.

| Sub-issue | Title | Owner |
|---|---|---|
| [#18](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/18) | Data source survey | C |
| [#19](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/19) | Development vs. full universe | C |
| [#20](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/20) | Raw layer contract | C |
| [#21](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/21) | Staging layer contract | C |
| [#22](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/22) | Curated layer contract | C |
| [#23](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/23) | Warehouse contract (star schema) | C |

### [#3](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/3) Ingest: Raw layer (Bronze)

Stores source data exactly as received: daily prices, the security master (including delisted names) and splits/dividends. Anything downstream can be rebuilt from here.

| Sub-issue | Title | Owner |
|---|---|---|
| [#26](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/26) | Daily price ingestion to MinIO | B |
| [#27](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/27) | Security master (tickers, sectors, delisted) | B |
| [#28](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/28) | Splits and dividends | B |
| [#37](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/37) | Full-universe historical backfill | B |

### [#4](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/4) Quality: Metadata & data-quality framework

Logs every run to PostgreSQL and checks the data after each step: schema, trading-calendar gaps, suspicious splits. Bad data is stopped before it spreads.

| Sub-issue | Title | Owner |
|---|---|---|
| [#24](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/24) | PostgreSQL meta schema + logging helper | C |
| [#25](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/25) | DQ check framework v1 | C |
| [#31](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/31) | Trading calendar + gap checks | B |
| [#54](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/54) | Split detection report | B |
| [#55](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/55) | Gap distribution + fill policy | B |

### [#5](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/5) Spark: Staging layer (Silver)

Spark turns raw files into clean, typed, de-duplicated, split-adjusted prices with daily returns.

| Sub-issue | Title | Owner |
|---|---|---|
| [#29](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/29) | Cleaning job (types + dedup) | B |
| [#30](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/30) | Split adjustment + daily returns | B |

### [#6](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/6) Warehouse: DuckDB star schema

Fact and dimension tables that the strategy and dashboard query. Loads are idempotent, and security history is kept with SCD Type 2.

| Sub-issue | Title | Owner |
|---|---|---|
| [#32](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/32) | DuckDB DDL | C |
| [#33](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/33) | Idempotent load of fact_daily_price | C |
| [#34](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/34) | SCD Type 2 for dim_security | C |
| [#44](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/44) | Load pair stats, signals, backtest | D |

### [#7](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/7) Orchestration: Airflow daily DAG

Chains every step into one scheduled job, then proves it can be re-run, backfilled and can fail safely.

| Sub-issue | Title | Owner |
|---|---|---|
| [#35](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/35) | Daily DAG v1 (extract → clean → load) | A |
| [#36](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/36) | Idempotency + backfill test | A |
| [#38](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/38) | Failure handling tests | A |
| [#45](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/45) | DAG v2 with pair + signal tasks | D |

### [#8](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/8) Pairs: Screening, signals & backtest (Gold)

Generate candidate pairs, keep the cointegrated ones, compute rolling z-scores and signals, and backtest across a parameter grid.

| Sub-issue | Title | Owner |
|---|---|---|
| [#39](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/39) | Pair generation + correlation filter | D |
| [#40](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/40) | Cointegration test (Engle-Granger) | D |
| [#41](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/41) | Pair-count funnel | D |
| [#42](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/42) | Rolling z-score + signals | D |
| [#43](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/43) | Backtest with parameter grid | D |

### [#9](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/9) Dashboard: Streamlit app

A pair explorer and a data-quality monitor, fed by summary tables the DAG refreshes.

| Sub-issue | Title | Owner |
|---|---|---|
| [#46](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/46) | Summary tables refreshed by DAG | D |
| [#47](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/47) | Pair explorer page | D |
| [#48](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/48) | Data-quality monitoring page | D |

### [#10](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/10) Benchmark: Experiments & evidence

Eight experiments that justify the design choices with numbers. They are the main evidence in the report.

| Sub-issue | Title | Owner |
|---|---|---|
| [#49](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/49) | Row store vs. column store | C |
| [#50](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/50) | Partition pruning + sort-based skipping | B |
| [#51](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/51) | PostgreSQL indexes with EXPLAIN ANALYZE | A |
| [#52](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/52) | Spark data skew (salting / repartition) | B |
| [#53](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/53) | Survivorship bias | D |
| [#56](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/56) | Broadcast vs. shuffle join | B |
| [#57](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/57) | Rolling stats — DuckDB SQL vs. Spark | D |
| [#58](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/58) | Resource config per experiment | A |

### [#11](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/11) Delivery: Report, README & demo

Lineage diagram, README with a one-command demo, final report, and a rehearsed presentation.

| Sub-issue | Title | Owner |
|---|---|---|
| [#59](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/59) | Data lineage diagram | C |
| [#60](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/60) | README + one-command demo | A |
| [#61](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/61) | Final report | All |
| [#62](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/62) | Presentation + demo rehearsal | All |

## Glossary

| Term | Issues | Meaning |
|---|---|---|
| **Raw / Staging / Curated** | #20–#22 | The three lake layers (Bronze / Silver / Gold): as received, cleaned, business-ready. |
| **Idempotent load** | #33 #36 | Loading the same day twice gives the same result with no duplicates, so retries and backfills are safe. |
| **SCD Type 2** | #34 | When a security changes sector or is delisted, add a new row with valid-from/to dates instead of overwriting. |
| **Survivorship bias** | #27 #53 | Backtesting only on stocks that still exist inflates returns; the security master keeps delisted names. |
| **Dev vs. full universe** | #19 #37 | Build on a small ticker set; backfill the full set once the pipeline is stable. |
| **Cointegration (Engle-Granger)** | #40 | Stronger than correlation: tests that the spread between two prices is stationary. |
| **Pair-count funnel** | #41 | Pairs surviving each filter: all combinations → correlation → cointegration → tradable. |
| **S3A** | #14 | Hadoop connector that lets Spark read and write MinIO as if it were Amazon S3. |
| **Partition pruning** | #50 | Files are split by date, so a one-month query skips every other file. |
| **Data skew / salting** | #52 | One oversized key stalls a Spark task; salting spreads it across tasks. |
| **Broadcast vs. shuffle join** | #56 | Copy a small table to every worker instead of reshuffling both tables. |
| **Row store vs. column store** | #49 #51 | PostgreSQL stores rows together; DuckDB/Parquet store columns, much faster for analytics. |

---
*Stack: Docker, MinIO (S3A), PostgreSQL, PySpark, Airflow, DuckDB, Streamlit. Data vendor still open ([#18](https://github.com/KiraZhang-Keqi/2026-694-PairLake/issues/18)).*
