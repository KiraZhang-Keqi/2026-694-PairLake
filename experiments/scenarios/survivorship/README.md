# Survivorship bias: survivors-only vs point-in-time universe (#53)

**Evidence status:** Candidate-level survivorship difference demonstrated. **Full issue DoD not yet met**: original PostgreSQL DQ-check and issue-impact rows were not included in the team snapshot, and no matched pair-level trading-performance reversal is established for the focus pair.

## Reproduction context

- Dataset: restored team snapshot `data-2026-12-04` (manifest timestamp `2026-12-04T18:00:39+00:00`).
- Formation: **2022-01-03 through 2023-12-29**; test: **2024-01-02 through 2024-12-31**.
- Before: `yf_clean_survivors`; after: `yf_clean_pit`; see `config/scenarios.yml` (`survivorship`).
- Source of aggregate and focused results: local real-data dashboard API `GET /api/story?scenario=survivorship`, backed by the restored DuckDB database. `aggregate_comparison.csv` stores the returned values, not recomputed performance statistics. `focus_pair_trace.csv` stores the explicitly observed example.

## Before/after comparison

| Metric | Survivors-only | Point-in-time |
|:--|--:|--:|
| Same-sector funnel pairs | 7,974 | 7,984 |
| Traded pairs (default parameters, aggregate) | 26 | 26 |
| Mean traded-pair Sharpe | −0.2940 | −0.2940 |
| Mean return (as returned by API) | −2.084% | −2.084% |
| Total trades | 90 | 90 |
| Additional candidate pairs in PIT | — | **10** |

`BAC:FRCB` is **`not_in_universe`** in survivors-only but reaches **`same_sector`** in PIT. The API associates this difference with `universe_filter` checks on `FRCB`; other exposed FRCB examples include `C:FRCB`, `FITB:FRCB`, `FRCB:JPM`, `FRCB:KEY`, `FRCB:PNC`, and `FRCB:USB`. The pair has **no Sharpe or return comparison** in the API. `same_sector` is not the same as passing correlation or cointegration and **does not indicate the pair traded**. Aggregate trading metrics are unchanged in the recorded 2024 test period.

## Delisting and coverage caveat

The project staging handoff (`docs/handoffs/raw_staging.md`, *Known data caveats*) documents First Republic's delisting date as **2023-04-28**, a retained yfinance PIT history of **331 rows (2022-01-03 through 2023-04-27)**, and the **2023-04-28 price crash quarantined by `price_jump`**. The PIT variant excludes later OTC observations as `after_delist`; the survivors-only variant excludes FRCB through `universe_filter`. This is **documented pipeline behavior**, not independent re-verification of the raw count or of PostgreSQL check/impact records for the restored snapshot. The proportion of delisted names with usable source coverage (N of M) was **not independently calculated** here; consult `docs/sources.md` and raw/staging lineage to quantify it before claiming DoD completion.

## Detection, action, and impact provenance

- **Observed in dashboard API:** `BAC:FRCB` stage difference and linked `universe_filter` check on `FRCB`.
- **Documented policy:** survivor filtering removes FRCB; PIT staging cuts prices by delist date; an anomalous final-day price is quarantined by `price_jump` (see handoff).
- **Not independently verified:** a corresponding row in `meta.dq_check_results`, its precise action and `run_id`, and matching row(s) in `meta.dq_issue_impact`. The team snapshot exported DuckDB and lake objects, **not the source PostgreSQL metadata history**. Obtain these from the original metadata environment or reproduce a documented run before marking these acceptance criteria satisfied.

## Demo visual and narrative

See `survivorship_comparison.svg`. **Presentation narrative:** Comparing the same research window with a survivors-only universe and a point-in-time universe reveals a selection blind spot: ten additional candidate pairs appear when historically relevant delisted securities are represented. For example, BAC–FRCB is absent from the survivors-only universe but becomes eligible for the same-sector screening stage under the point-in-time rules. The pipeline's `universe_filter` attribution explains this difference, while the documented delisting cutoff prevents post-delisting OTC prices from being treated as valid observations. Importantly, these additional candidates do not translate into an observed change in 2024 traded-pair aggregate results; the finding is about **selection completeness and traceability**, not a demonstrated improvement in trading profitability.

## Remaining DoD items

- [x] Compare the two named variants and provide aggregate results and a specific pair-level stage flip.
- [x] Include a demo visual and one-paragraph narrative.
- [ ] Verify same-pair, same-parameter Sharpe/return/trade comparison *where available*; the focus pair has no paired backtests.
- [ ] Independently quantify N of M delisted-price coverage across the intended universe.
- [ ] Link original `meta.dq_check_results` and `meta.dq_issue_impact` records with actual IDs/run dates/actions.
- [ ] Review the storyline with the team before closing issue #53.

This report does not claim that the earlier BAC–FRCB prototype Sharpe reversal (+1.71 to −2.48 in `docs/demo_storyline.md`) was reproduced by the 2024 experiment.
