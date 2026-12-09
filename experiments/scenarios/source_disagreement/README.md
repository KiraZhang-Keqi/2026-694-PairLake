# Scenario: data source disagreement — yfinance vs. Tiingo (#73)

**Question.** Two vendors deliver "the same" daily prices. Where do they disagree, does the pipeline notice, and does
the disagreement change which pairs the research accepts?

**Short answer.** On the 187 dev-universe tickers both sources deliver, they agree on 99.5 % of 135,603 ticker-days to
within 0.5 %. The new `source_disagreement` check (`dq/source_check.py`) finds **640 failing ticker-days in 12
issues on 6 tickers**: Tiingo repeating the previous day's close (FLUT, TLN), a small print difference (VRT), a gap-filled yfinance day 85 % off the real Tiingo
print (ENLT), days only one source has (CEG, ENLT), and the big one: **Tiingo serves NBIS (ex-Yandex) at a frozen
$18.94 with zero volume for the 2½ years its trading was halted**, where yfinance has no rows at all. Linked to pairs
(#69), the issues touch 446 pairs and explain 116 verdict changes (all NBIS pairs exist only on Tiingo data, and are
rejected there). The **traded book is identical**: the same 26 pairs, the same Sharpe (−0.294) on both sources. Where
the sources disagree, the tickers are halted, newly listed or foreign; the liquid large caps that make it to a trade
agree. A second source earns its keep by catching data problems, not by changing the book.

The issue title says Stooq: Stooq's CSV endpoint is behind a JavaScript challenge, so the second source is Tiingo
(decision in #18, docs/sources.md).

## Narrative

The two variants differ only in their source: `tiingo_clean_survivors` vs. `yf_clean_survivors`, same cleaning
profile (gap fill, split adjustment, quarantine), same survivors-only universe, same pair code and gates. Tiingo ships
unadjusted prices with a split factor; yfinance ships split-adjusted prices; staging turns both into the same basis
(split-adjusted `adj_close`), so any difference that remains comes from the vendor. Coverage differs before a single
price is compared: Tiingo's free tier was pulled for the 191 dev tickers only, and 4 of them have no Tiingo data
(EMA among them: 54 utility pairs exist only on yfinance).

## Detection: the `source_disagreement` check

`python -m dq.source_check` compares the two variants' staged prices per ticker-day (only tickers both have) and logs
one `meta.dq_check_results` row per ticker and run of consecutive failing trading days (variant
`tiingo_clean_survivors`, dataset `wh.fact_daily_price`, severity major, action **warn**: the sources are kept as
separate variants, nothing is dropped). Reasons: `close_diff` (both real, > 0.5 % apart), `filled_vs_real` (one side
gap-filled), `missing_in_reference` / `missing_in_variant` (day in one source only). Unit tests:
`tests/test_source_check.py`.

| result_id | Ticker | Days | Reason | Max \|diff\| | What it is |
|---:|---|---|---|---:|---|
| 3339 | NBIS | 2022-01-03 → 2024-05-09 (591) | `missing_in_reference` | — | Tiingo carries the halted Yandex line (Feb 2022 – Oct 2024): close stuck at 18.94, volume 0 on 250 of 250 days in 2023; yfinance has nothing until 2024-10-21 |
| 3340 | NBIS | 2024-10-18 (1) | `missing_in_reference` | — | first day after the relisting, yfinance one day later |
| 3334 | ENLT | 2023-02-10 (1) | `filled_vs_real` | 583 % | yfinance gap-filled 2.60 vs. Tiingo's first real print 17.75 |
| 3335 | ENLT | 2023-01-03 → 02-09 (27) | `missing_in_variant` | — | yfinance has 27 days before Tiingo's first day (Nasdaq listing 2023-02-10) |
| 3333 | CEG | 2022-01-19 → 02-01 (10) | `missing_in_variant` | — | when-issued days after the Exelon spin-off, yfinance only |
| 3336–3338 | FLUT | 3 runs, 4 days in 2022 | `close_diff` | 5.7 % | mostly Tiingo repeating the previous day's yfinance close (one-day lag) |
| 3341–3343 | TLN | 3 runs, 5 days in 2024 | `close_diff` | 1.2 % | Tiingo one day behind yfinance on thinly traded days |
| 3344 | VRT | 2023-02-16 (1) | `close_diff` | 0.7 % | small print difference |

The other check of the scenario, `price_jump`, also differs by source: Tiingo's NBIS drop on 2022-02-25 (−44 %, the
halt) is quarantined in the Tiingo variant; yfinance never sees it.

```sql
SELECT result_id, ticker, date_from, date_to, rows_failed, detail->>'reason' AS reason
FROM meta.dq_check_results WHERE check_name = 'source_disagreement' ORDER BY ticker, date_from;
```

## Before / after

Dev universe, formation 2022-01-03 → 2023-12-29, test 2024, default parameters (`results/summary.md`):

| | Before: `tiingo_clean_survivors` | After: `yf_clean_survivors` |
|---|---:|---:|
| Pairs screened | 8,034 | 7,974 |
| Pass correlation | 160 | 160 |
| Pass cointegration | 26 | 26 |
| Traded | 26 | 26 |
| Avg. Sharpe of traded pairs | −0.294 | −0.294 |
| Median total return | −2.08 % | −2.08 % |
| Trades | 90 | 90 |

**168 verdict changes, none involving a trade** (`results/changes.csv`):

| Change | Pairs | Cause |
|---|---:|---|
| screened on Tiingo, absent on yfinance | 114 | NBIS: Tiingo's frozen-price history makes it screenable; 111 rejected for correlation (a constant price has no co-movement), 3 for short history |
| absent on Tiingo, screened on yfinance | 54 | EMA has no Tiingo data (coverage): every one of its pairs |

The focus pair QCOM:TXN gets the same verdict on both sources (correlation 0.76, below 0.8).

![Before/after chart](results/chart.svg)

## Impact evidence (`meta.dq_issue_impact`)

`python -m dq.impact --scenario source` (variant `tiingo_clean_survivors`, baseline `yf_clean_survivors`):

| Check | Issues linked | Impact rows | Pairs touched | Verdict changed |
|---|---:|---:|---:|---:|
| `source_disagreement` | 8 | 732 | 446 | 116 |
| `price_jump` (quarantine) | 1 | 114 | 114 | 114 |
| `price_jump` (minor, warn) | 4 | 246 | 236 | 2 |

Per ticker: every one of NBIS's 114 pairs changes verdict (it is not in the yfinance funnel at all); CEG, ENLT, FLUT
and VRT each touch 54–114 pairs in the formation window and change 1 each. TLN's issues are in 2024 and its pairs
have no backtest, so they link to no pair.

## Reproduce

```bash
X="docker compose -f infra/docker-compose.yml exec -T airflow-scheduler"
$X python -m dq.source_check                 # log the issues (add --dry-run to only print them)
$X python -m dq.impact --scenario source     # link them to pairs
$X python warehouse/refresh_summaries.py     # dashboard tables
$X python experiments/scenarios/report.py source
```

Data: team snapshot `data-2026-12-04`; check run 2026-12-09.
