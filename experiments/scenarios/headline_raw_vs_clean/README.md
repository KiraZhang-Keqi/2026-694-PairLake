# Headline scenario: naive prices vs fully controlled PIT (#76, consolidated into #53)

**Evidence status:** Cross-variant differences observed; **the specified profitable-before-cleaning reversal was not reproduced** in the restored 2024 experiment. This report intentionally does not claim issue #76's full Definition of Done is satisfied.

## Reproduction context

- Dataset: team snapshot `data-2026-12-04`, real-data dashboard `GET /api/story?scenario=hero`.
- Formation: **2022-01-03 through 2023-12-29**; test: **2024-01-02 through 2024-12-31**.
- Before: `yf_raw_survivors`; after: `yf_clean_pit`, as configured in `config/scenarios.yml` (`hero`).
- Default-parameter aggregate statistics below come from the API; same-pair/parameter backtest joins were performed read-only on `fact_backtest_result` and `dim_variant`.

## Aggregate before/after comparison

| Metric | Raw survivors | Clean PIT |
|:--|--:|--:|
| Funnel pairs | 7,974 | 7,984 |
| Traded pairs | 25 | 26 |
| Mean traded-pair Sharpe | −0.3067 | −0.2940 |
| Median return (as returned by API) | −2.165% | −2.084% |
| Total trades | 86 | 90 |

The export's `mean_total_return` column retains its original name, but the API's `ret` statistic is the median.

### Matched-backtest audit

Using an **inner join on `pair_id`, `param_set_id`, `test_start_key`, and `test_end`**, there are **450 matched pair-parameter-test records**, and **zero** cases where `raw.total_return > 0` but `clean.total_return <= 0`. These are matched records, **not 450 distinct pairs**. The hero API returned **14 decision-change records**, but **none had a Sharpe value in both variants**. Thus neither result establishes the stipulated profitable-to-unprofitable outcome. These checks do **not** rule out pairs that traded in only one variant or pairs with a positive-to-positive deterioration in Sharpe; those require a separate analysis and cannot be asserted here.

## Illustrative, verified pair-level change

In the hero API, `CNP:SRE` moves from `same_sector` in raw data to `traded` in clean PIT, with a linked **`price_jump`** on SRE dated **2023-08-22**. This illustrates a changed research decision, **not** a profitable raw strategy that failed after cleaning. Its cleaned-variant Sharpe is approximately **0.0247**, cleaned return approximately **−0.0138%**, and the raw values are unavailable because it did not reach trading. The `BAC:FRCB` example is instead a universe-inclusion difference (`not_in_universe` to `same_sector`).

The prototype in `docs/demo_storyline.md` reports BAC–FRCB Sharpe +1.71 to −2.48 around a delisting cutoff. This is **historical prototype evidence for a different context**, not a result from the restored 2024 test window (First Republic was delisted in 2023). Do not paste those values into the current comparison table.

## DQ provenance and open requirements

The dashboard API lists linked checks such as `price_jump` and `universe_filter`. The restored team archive does not contain the original PostgreSQL metadata, so rows in `meta.dq_check_results` and `meta.dq_issue_impact` and their recorded actions/run IDs have **not** been independently verified. Do not claim a multi-step causal decomposition or each automatic fix's individual contribution based on the two-endpoint comparison alone.

See `headline_comparison.svg` for a presentation visual that communicates the *observed result and non-result* transparently.

## Demo narrative

The naive and fully controlled variants do not necessarily select the same trading opportunities. In the restored 2024 evaluation, the raw variant yields 25 traded pairs and the fully cleaned point-in-time variant yields 26, with modestly different aggregate performance. The example `CNP:SRE` progresses farther through the decision funnel after cleaning, with a price-jump check linked to the change. However, the 450 identical pair-and-parameter backtests do **not** include a positive-to-nonpositive return reversal. The platform therefore demonstrates that data handling changes decisions and provides traceable attributions, while the specific headline profitability-reversal claim remains unproven for this evaluation window.

## Remaining DoD items

- [x] Report actual raw vs fully cleaned aggregate results.
- [x] Audit matched backtests for a sign-changing total-return outcome.
- [x] Provide an accurate demo visual and narrative.
- [ ] Establish the claimed positive-to-nonpositive *trade* outcome (or seek team acceptance of a revised, evidence-based headline).
- [ ] Show each control's incremental effect with matched intermediate variants, if claiming a stepwise causal storyline.
- [ ] Independently verify DQ metadata rows and action linkage from the source PostgreSQL environment.
