# PairLake — final report (draft for team review, #61)

> **Status: draft assembled from the evidence in this repository (2026-12-09).** Every number links to the folder
> it comes from. Sections A–D follow the split in #61; each owner should check their section, fill the items marked
> **TODO (team)**, and sign off below. Not yet done: review by all four members, the presentation and the rehearsal
> (#62).

| Reviewer | Section | Reviewed |
|---|---|---|
| Tanvi | A — orchestration, failure handling, corrupted data, demo | ☐ |
| Kira | B — sources, raw + staging, split + source scenarios, partition + skew | ☐ |
| Maggie | C — contracts, variants, DQ framework, impact, warehouse + SCD2, ticker change, row vs. column | ☐ |
| Anjaneya | D — pair logic, variant runs, survivorship + headline, dashboard, lineage | ☐ |

## 1. Introduction

Pairs trading research is sensitive to data errors: an unadjusted split looks like a −90 % day, a missing delisted
stock hides the losses of the pairs that contained it, a stale vendor print moves a z-score past its entry threshold.
PairLake is a local, zero-cost data platform for daily US equity prices that **detects these problems
automatically, handles them by rule, and shows how each one changes the research conclusion**. The pairs strategy is
the test workload, not the product: the same pairs are screened and backtested on six versions of the data
(`config/variants.yml`), and every data-quality issue is linked to the pairs it touches.

**TODO (team):** the challenge table from the proposal, one row per challenge → section of this report.

## 2. Architecture

[docs/lineage.md](../lineage.md) (architecture slide): sources (yfinance, Tiingo, SEC bulk files, manual lists) →
raw (MinIO, append-only) → staging (Spark, one output per data variant) → curated (Spark pair jobs) → DuckDB star
schema → dashboard; PostgreSQL `meta` records every run, check and issue → pair link; failed rows go to quarantine.
Orchestrated by Airflow (`pairlake_daily`, `pairlake_variants`, `pairlake_windows`).

| Layer | Volume (dev / milestone) | Contract |
|---|---|---|
| Raw prices | 136,613 dev rows; milestone universe 1,200 tickers 2020–2024 | [raw.md](../contracts/raw.md) |
| Staging, 6 variants | 5,855,152 rows loaded (2020–24); 3,684,899 in the 2022–24 warehouse | [staging.md](../contracts/staging.md) |
| Curated | 6 variants × 1 formation window: ~8,000 pairs screened each, 938,952 signal rows | [curated.md](../contracts/curated.md) |
| Warehouse | DuckDB, 277 MB | [warehouse.md](../contracts/warehouse.md) |

## 3. Platform value: bad data → detection → handling → changed conclusion (main section)

Index: [experiments/scenarios/](../../experiments/scenarios/README.md). Each scenario compares two variants that
differ in one data rule; same pairs, code and parameters.

| Scenario | Detection | Handling | Effect on the research |
|---|---|---|---|
| [Stock split](../../experiments/scenarios/stock_split/README.md) | `price_jump` → `split_not_adjusted` (74 tickers) | split factor applied | SRE split inside the formation window: CNP:SRE rejected (corr 0.43) → traded (0.81); 4 verdict changes. What-if: AMD:NVDA +0.60 Sharpe on raw prices, −0.44 adjusted |
| [Source disagreement](../../experiments/scenarios/source_disagreement/README.md) | new `source_disagreement` check: 12 issues on 6 tickers | logged, sources kept as variants | Tiingo serves NBIS at a frozen price for 2½ years of halt; 116 verdict changes, identical traded book |
| [Missing days / corrupted data](../../experiments/scenarios/missing_days_corrupted_data/README.md) | `missing_days`, `price_jump`, `unique_key` on injected faults | fill / quarantine / fix | **TODO (Tanvi):** headline result |
| [Ticker change](../../experiments/scenarios/ticker_change/README.md) | `ticker_change` | SCD2 mapping | 111 META pairs rejected for short history without the mapping |
| [Survivorship](../../experiments/scenarios/survivorship/README.md) | `universe_filter`, `after_delist`, `delisted_price_coverage` | point-in-time universe, post-delist rows quarantined | yfinance covers 1 of 3 failed banks, Tiingo 3 of 3; traded through 2023, every FRCB pair loses ~3 log units |
| [Headline](../../experiments/scenarios/profitable_before_cleaning/README.md) | all of the above | all fixes | 0 of 9 profitable raw pairs fail in the real book; 14 verdict changes, each traced to an issue |

**Finding to state plainly.** In this window (formation 2022–23, test 2024, dev universe) the cleaning changes
*which pairs are considered* and *explains every difference*, but barely moves the traded book (avg. Sharpe −0.307
→ −0.294). Where a data problem sits on a traded leg (what-ifs), it decides the sign of the result. That is the
platform's value: the problem is caught before it reaches a trade, and every changed verdict has a logged cause.

Gap handling: real gaps are rare and pipeline-made; on injected gaps, leaving a day missing beats forward-filling
([experiments/gaps/](../../experiments/gaps/README.md), #55).

## 4. Section A — orchestration, failure handling, demo (Tanvi)

- DAG v2 and its limitations: [docs/daily_dag_v2.md](../daily_dag_v2.md); variants DAG; windows DAG.
- Idempotency and backfill: [experiments/idempotency/](../../experiments/idempotency/README.md) (rerun gives the same
  counts; e.g. 187 raw / 186 staging and warehouse rows on 2024-06-10).
- Failure handling: [docs/failure_handling.md](../failure_handling.md),
  [experiments/failure_handling/](../../experiments/failure_handling/README.md): price ×100 → `price_jump`, duplicate
  day → `unique_key`, dropped day → `missing_days`; final-failure callback records the attempt that ran (#38).
- One-command demo: README "Synthetic demo" (`make demo`).
- **TODO (Tanvi):** corrupted-data scenario summary, demo walkthrough.

## 5. Section B — sources, raw + staging, experiments (Kira)

- Sources ([docs/sources.md](../sources.md)): yfinance (`close` split-adjusted as of download, `adj_close` also
  dividend-adjusted); Stooq blocked, so Tiingo (unadjusted + split factor, keeps delisted names, free tier → dev
  universe only); SEC bulk files for the security master (automated requests get 403).
- Raw + staging: append-only raw, per-variant staging with quarantine, split adjustment, gap policy, ticker mapping,
  universe rule ([staging.md](../contracts/staging.md)); split detection report
  ([experiments/split_detection/](../../experiments/split_detection/report.md): 83 confirmed splits, 0 missing).
- Partition pruning ([experiments/partitioning/](../../experiments/partitioning/README.md)): a one-month query reads
  19 of 1,258 files (0.9 of 20.2 MiB); sorting lets a one-ticker query read 1 of 35 row groups, but not with one
  small file per day.
- Data skew ([experiments/skew/](../../experiments/skew/README.md)): sector-partitioned join, slowest task 8.4× the
  median; size-aware partitions 2.0×, salting 1.6× (but twice as slow overall).
- Split and source scenarios: section 3.

## 6. Section C — contracts, variants, DQ, warehouse (Maggie)

- Contracts per layer: [docs/contracts/](../contracts/README.md); variant registry: [docs/variants.md](../variants.md).
- DQ framework ([dq/README.md](../../dq/README.md)): every check has a severity and an action (block / quarantine /
  fix / warn); one issue row per ticker and date range; checks by layer as logged: [lineage.md §3](../lineage.md).
- Impact table (#69): `meta.dq_issue_impact` links each issue to the pairs whose formation or test window it touches
  and flags verdict changes; 2,815 rows after the source check.
- Warehouse + SCD2: `dim_security` with stable `security_id` across ticker changes; ticker-change scenario.
- Row vs. column ([experiments/row_vs_column/](../../experiments/row_vs_column/README.md)): DuckDB 38–66× faster on
  research queries over 10.4M rows, about a third of the disk; PostgreSQL wins point lookups.
- Indexes ([experiments/indexes/](../../experiments/indexes/README.md)): B-tree on `(security_key, date_key)` and
  `(date_key)`: 6.5× on a 30-day range aggregation, 1.9× on a range join, 1.0× on a point lookup.
- Broadcast vs. shuffle join ([experiments/joins/](../../experiments/joins/README.md)): broadcast shuffles 0 bytes
  instead of 774 MB, 4.2× faster on 11.7M rows.

## 7. Section D — pairs, variants, dashboard (Anjaneya)

- Pair logic ([curated.md](../contracts/curated.md)): same-sector pairs → return correlation ≥ 0.8 (≥ 250
  observations) → Engle-Granger p < 0.05 → 60-day z-score signals (enter 2, exit 0.5) → backtest over a grid of 18
  parameter sets.
- Funnel per variant ([experiments/funnel/](../../experiments/funnel/README.md)): ~16,500 possible pairs → ~8,000
  same-sector → 156–161 correlated → 25–26 traded; verdict flips across variants:
  [experiments/variants/verdict_flips.csv](../../experiments/variants/verdict_flips.csv).
- One full pair run for one variant takes 365 s on Spark local[4] ([runtime.md](../../experiments/funnel/runtime.md)).
  Per-variant metrics are in [metrics_by_variant.csv](../../experiments/variants/metrics_by_variant.csv). At the default
  parameters, 2024 returns average −2.7%, with 35% of pairs profitable, and the result is the same for every adjusted
  variant.
- Rolling statistics DuckDB vs. Spark ([experiments/window_functions/](../../experiments/window_functions/README.md)).
- Dashboard: summary, impact analysis per scenario, issue inspector, pair audit trail.
- **TODO (Anjaneya):** dashboard screenshots, survivorship + headline narrative for the slides.

## 8. Lessons and limitations

- Free data limits scope: Tiingo only for the dev universe; SEC needs manual bulk downloads; Stooq unreachable.
- One formation window in the warehouse; the strongest effects show up in what-ifs (forced pairs, shifted windows),
  which the report must label as such.
- Contract target "≥ 1M rows per variant" is met on the whole fact table, not per yfinance variant after the
  2022–24 cut (~853k): **TODO (team)** decision recorded in #19.
- **TODO (team):** conclusion.
