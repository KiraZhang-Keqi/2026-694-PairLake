# Board v2 — aligning PairLake with the professor's feedback

## Why

The professor's feedback, in short: show the value of the **platform**, not the trading strategy. Focus on data-quality failures (splits, missing days, ticker changes, survivorship, source differences), show how bad data leads to bad conclusions, avoid price charts / top-pairs dashboards, plan the visual story early, and build a prototype now.

Board v1 put the strategy at the centre: the P0 dashboard was a pair explorer with price charts and a top-pairs table; the data-quality scenarios were scattered P1 reports in Phase 5; two of the suggested scenarios had no issue at all; and there was no way to compare results across versions of the data.

## Feedback → board mapping

| Professor's point | Where it is covered now |
|---|---|
| Value of the platform, not strategy results | New P0 epic #65 *Scenarios*; dashboard epic #9 rewritten and promoted to P0 |
| Profitable before cleaning, fails after | #76 headline scenario (new) |
| Survivorship bias | #53 → moved into #65, now P0; delisted sourcing decided in #18 (Phase 1) |
| Pipeline failure from missing/corrupted data | #74 scenario (new), #38 adds silent bad-data injection (`dq/inject.py`) |
| Before/after stock split | #72 scenario (new); #30 keeps both adjusted and unadjusted variants |
| Different data sources → different outcomes | #73 scenario (new); Stooq becomes a second ingested source (#18, #26) |
| Ticker changes | #75 scenario (new); #34 SCD2 stitches FB → META |
| Insights a notebook can't give | Data variants (#67, #68), DQ severity + actions (#25), issue → pair impact (#69), audit trail (#47), comparison page (#70) |
| Visually explain pipeline + decisions | #71 storyline (Phase 2, new); #59 becomes a decision-flow diagram, P0 |
| Prototype early | #66 notebook prototype (Phase 1, new) |
| Avoid price charts / top-pairs dashboards | #47 pair explorer → pair audit trail; #43 DoD no longer exports a top-10 table |

## New issues

| # | Title | Owner | Priority |
|---|---|---|---|
| 65 | Scenarios: Bad data → bad conclusions (platform value) — epic | — | P0 |
| 66 | Scenario: Notebook prototype — one pair, before vs. after cleaning | All | P0 |
| 67 | Quality: Data variant registry + variant config | C | P0 |
| 68 | Pairs: Run screening + backtest for every data variant | D | P0 |
| 69 | Quality: Issue → affected pairs impact table | C | P0 |
| 70 | Dashboard: Before/after variant comparison page | D | P0 |
| 71 | Scenario: Demo storyline + visual plan | All | P0 |
| 72 | Scenario: Stock split — unadjusted vs. adjusted prices | B | P0 |
| 73 | Scenario: Data source disagreement (yfinance vs. Stooq) | B | P0 |
| 74 | Scenario: Missing days and corrupted data → pipeline response | A | P0 |
| 75 | Scenario: Ticker change (FB → META) | C | P0 |
| 76 | Scenario: Pair that looks profitable before cleaning but fails after | D | P0 |

#63 and #64 were already taken by pull requests, so new issues start at #65.

## Changed issues

**Architecture (contracts, before anything is built)**
- #2, #21, #22, #23: every staging/curated/warehouse table carries `variant_id` + `run_id`; new `dim_variant`, `fact_pair_funnel` (stage + reject reason per pair), quarantine area, `meta.data_variants`, `meta.dq_issue_impact`.
- #20: raw is partitioned by `source=`; unadjusted and source-adjusted close stored side by side.
- #24, #25 (+ #4 epic): checks get a severity and an automatic action (`block` / `quarantine` / `fix` / `warn`); new `price_jump` check; impact logging.

**Sources and universe**
- #18: Stooq is a second ingested source; delisted-ticker coverage is measured now, not in Phase 5.
- #19: dev universe must contain every scenario ticker; full universe must reach ≥ 1M rows (course requirement).
- #26, #27: ingest from two sources; ingest delisted price history; keep ticker-change history.
- #37: full backfill P1 → **P0** (needed for the 1M-row requirement).

**Pipeline**
- #29: bad rows go to quarantine with a reason instead of being silently dropped.
- #30: split adjustment per variant; unadjusted variant kept; big moves logged as DQ issues.
- #31: each gap logged as an issue (ticker + date range) so its impact can be traced.
- #33, #44: loads are per variant; #44 also loads the pair funnel.
- #34: SCD2 adds a stable `security_id` so FB + META is one continuous history.
- #35: DAG routes DQ results by severity instead of always skipping downstream.
- #38: adds scenario 4 — plausible-but-wrong data that doesn't crash — and `dq/inject.py`.
- #45: adds the impact task and a `pairlake_variants` fan-out DAG.

**Pairs**
- #39, #40: write stage + reject reason for every pair.
- #41: one funnel per variant, side by side.
- #43: one row per variant × pair × parameter set; DoD no longer exports a top-10 table.
- #55: gap-fill policies compared on backtest verdicts, not only on z-scores.

**Dashboard** (epic #9: P1 → **P0**, renamed *Platform-value app*)
- #46: new summary tables `summary_variant_compare`, `summary_issue_impact`, `summary_pair_audit` (P1 → P0).
- #47: *Pair explorer* → **Pair audit trail** (price/z-score only as a supporting view with issue markers).
- #48: *DQ monitoring* → **Pipeline run & issue inspector** (P1 → P0).

**Benchmarks** (kept, downgraded; epic #10 renamed *Performance experiments*)
- #49 row vs. column: P0 → P1. #52 skew: P0 → P1. #51 indexes: P1 → P2.
- #53 survivorship moved out of benchmarks into the scenarios epic (P1 → P0).

**Delivery**
- #59: lineage → **pipeline + decision-flow diagram** with every check and its action (P1 → P0).
- #60: `make demo` injects faults, runs all variants, opens the comparison page.
- #61, #62: report and slides are built around the scenarios; benchmarks come after.

## Owners: one scheme (A–D)

v1 used two conflicting schemes: `owner:M1–M4` labels in the script and A–D in `Architecture Map.md` (e.g. #25 was M2 in one and C in the other). v2 uses **A–D everywhere**; the `owner:M*` labels are deleted.

Moves that put work with the person who owns that layer:

| Issue | From → To | Reason |
|---|---|---|
| #18 Data source survey | C → B | B ingests the sources |
| #25 DQ check framework | M2/C → C | C owns `meta` and the impact table |
| #44 Load curated | D → C | C owns the warehouse |
| #45 DAG v2 | D → A | A owns the DAG |
| #48 Issue inspector page | D → A | A owns runs and failure handling |
| #59 Decision-flow diagram | C → D | D owns the visual story / app |

Load after the change: A 15 (Phase 1 infra mostly done), B 15, C 15, D 13, plus 4 shared.

## Milestones

- `Phase 1: Foundation` → `Phase 1: Foundation & Prototype`
- `Phase 4: Pairs & Signals` → `Phase 4: Pairs, Variants & Signals`
- `Phase 5: Experiments & Evidence` → `Phase 5: Scenarios & Benchmarks`

## How it was applied

`python3 pairlake_issues.py --migrate` edits issues #1–#62 in place (title, body, labels, milestone), creates #65–#76, re-parents #53, and keeps any labels it doesn't manage (e.g. `bug`). It checks every title before editing, backs up each changed body to `backup/`, and is safe to re-run.
