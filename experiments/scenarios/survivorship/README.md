# Scenario: survivorship bias — survivors-only vs. point-in-time universe (#53)

**Question.** A universe built from today's ticker list never contains the companies that failed. Does leaving them
out change what the pairs research concludes?

**Evidence status.** Candidate-level differences are demonstrated, but the full issue DoD is not yet established.
The team snapshot did not include the original PostgreSQL DQ-check and issue-impact history; the IDs below are
reported in the scenario evidence and have not been independently verified against the originating environment.
There is no matched pair-level trading-performance reversal for BAC:FRCB.

**Short answer.** It changes what the research *sees*, and in this window not what it *trades*. The dev universe has
three banks that failed in spring 2023: SIVB (delisted 2023-03-09), SBNY (2023-03-10) and FRCB (2023-04-28).
The survivors-only variant drops them (`universe_filter`, warn); the point-in-time variant keeps their history up
to the delist date and quarantines every price after it (`after_delist`, quarantine). With yfinance only FRCB has
pre-failure prices (**coverage 1 of 3**; SIVB has no rows, SBNY only post-delisting OTC rows); Tiingo has all three
(**3 of 3**). In the real run (formation 2022–23) the failures fall inside the formation window: the 10 FRCB pairs
(yfinance) and 33 SIVB/SBNY/FRCB pairs (Tiingo) are screened and all rejected (best: SBNY:WAL, correlation 0.81,
not cointegrated), so the traded book is identical. Move the formation to 2022 and the test to 2023, the question a
researcher faced in January 2023, and the picture changes (what-if below): none of these pairs passes the agreed
gates either, but every FRCB pair that a looser gate would let through holds a position into the collapse and loses
about 3 log units of spread (FRCB fell ~97 %), a loss a survivors-only backtest cannot show.

## Narrative

`config/variants.yml`: `yf_clean_survivors` (universe_mode `survivors`) and `yf_clean_pit` (`pit`) are the same
source and cleaning; only the universe rule differs. Survivors: a security delisted by the end of the data is removed
from every day. Point-in-time: it is in the universe on every day it was listed; `dim_security` (SCD2) carries its
`delisted_on`, rows after it are quarantined, so no backtest can trade a stock that no longer exists. Tiingo was added
as the second source partly for this scenario: yfinance no longer serves SIVB and SBNY's pre-2023 history
(docs/sources.md), so `tiingo_clean_pit` is the only variant with all three banks.

## Before / after (real run)

Dev universe, formation 2022-01-03 → 2023-12-29, test 2024, default parameters (`results/summary.md`):

| | Before: `yf_clean_survivors` | After: `yf_clean_pit` |
|---|---:|---:|
| Pairs screened | 7,974 | 7,984 (+10 FRCB pairs) |
| Pass correlation | 160 | 160 |
| Pass cointegration | 26 | 26 |
| Traded | 26 | 26 |
| Avg. Sharpe of traded pairs | −0.294 | −0.294 |
| Trades | 90 | 90 |

**10 verdict changes**, all FRCB pairs that exist only point-in-time, all rejected at correlation (0.32–0.66;
FRCB:WAL 0.66 is the closest). Focus pair BAC:FRCB: correlation 0.39. In `tiingo_clean_pit` the three banks add 33
pairs: 32 rejected at correlation (0.32–0.76) and SBNY:WAL passes correlation (0.81) but not cointegration (p 0.57).
Delisted pairs have 297–332 days of history in a 501-day window: the bank failed in the window.

![Before/after chart](results/chart.svg)

The snapshot dashboard API export is preserved in [aggregate_comparison.csv](aggregate_comparison.csv) and
[focus_pair_trace.csv](focus_pair_trace.csv), with a separate [comparison visual](survivorship_comparison.svg).
The API reported median return of −2.084% and mean Sharpe of −0.2940 for both variants. The export's
`mean_total_return` column retains its original name, but the API's `ret` statistic is the median. BAC:FRCB reached
`same_sector`, not a traded stage, and has no paired Sharpe or return values in this test window. The
[staging handoff](../../../docs/handoffs/raw_staging.md) documents 331 retained yfinance PIT rows for FRCB and
quarantine of its 2023-04-28 crash by `price_jump`; these details were not independently reverified from raw
data or PostgreSQL history in the snapshot.

## What-if: formed on 2022, traded through 2023 (`whatif.py`)

`python experiments/scenarios/survivorship/whatif.py` (`results/whatif.csv`) reruns the screening and the signal rule
of `spark_jobs/pair_signals.py` on `tiingo_clean_pit` for every same-sector pair of the three banks, formation 2022,
test 2023; a position open at the delist date is closed at the last price. Simplified P&L (position × spread change).

| Pair | Corr 2022 | Coint p | Passes gates | Last day | Entries | Open at delist | Max \|z\| | P&L 2023 |
|---|---:|---:|---|---|---:|---|---:|---:|
| FITB:SBNY | 0.786 | 0.52 | no | 2023-03-10 | 0 | — | 1.9 | 0.00 |
| SBNY:ZION | 0.749 | 0.26 | no | 2023-03-10 | 2 | — | 2.8 | +0.37 |
| FRCB:PNC | 0.689 | 0.69 | no | 2023-04-28 | 2 | long | 7.0 | **−3.20** |
| FRCB:WAL | 0.675 | 0.43 | no | 2023-04-28 | 1 | long | 5.7 | **−3.08** |
| FRCB:KEY | 0.658 | 0.63 | no | 2023-04-28 | 2 | long | 6.8 | **−3.03** |
| FRCB:ZION | 0.654 | 0.23 | no | 2023-04-28 | 2 | long | 7.1 | **−2.88** |
| FITB:FRCB | 0.648 | 0.72 | no | 2023-04-28 | 2 | short | 6.7 | **−2.12** |

(first rows; all 33 in `results/whatif.csv`.) The mean-reversion rule keeps buying FRCB's falling spread until the
stock is gone: every FRCB pair ends with an open position and a loss of 2–3 log units. At the agreed gates (0.8 /
0.05) none of the 33 pairs would have been traded, so the agreed book is protected by the gates, not by the data;
a researcher who loosens the correlation gate to 0.65 on a survivors-only universe would never see these losses.

## Detection evidence (`meta.dq_check_results`)

| result_id | Variant | Check | Severity | Action | Ticker | Days | Rows |
|---:|---|---|---|---|---|---|---:|
| 1717 | `yf_clean_survivors` | `universe_filter` | minor | warn | FRCB | 2023-12-29 → 2024-12-31 (latest window) | 253 |
| 1718 | `yf_clean_survivors` | `universe_filter` | minor | warn | SBNY | 2024-08-15 → 2024-12-31 | 96 |
| 1545, 1592 | `yf_clean_pit` | `after_delist` | major | **quarantine** | FRCB | 2023-05-01 → 2024-12-31 | 169 + 253 |
| 1593 | `yf_clean_pit` | `after_delist` | major | **quarantine** | SBNY | 2024-08-15 → 2024-12-31 | 96 |
| 1313–1315, 1331–1333 | `tiingo_clean_pit` | `after_delist` | major | **quarantine** | FRCB, SBNY, SIVB | from the day after each delist date | 1,299 |
| 2748 | — (raw) | `delisted_price_coverage` | minor | warn | — | yfinance: FRCB 1,259 rows (422 after delist), SBNY 97 (all after delist), **SIVB 0** | |

Quarantined rows go to `quarantine/staging/variant_id=<pit variant>/check=after_delist/`; the warehouse never sees
them, so a backtest cannot trade FRCB's post-failure OTC ticks.

```sql
SELECT variant_id, check_name, action, ticker, date_from, date_to, rows_failed
FROM meta.dq_check_results
WHERE check_name IN ('universe_filter', 'after_delist', 'delisted_price_coverage') AND NOT passed
ORDER BY variant_id, ticker, date_from;
```

## Impact evidence (`meta.dq_issue_impact`)

Variant `yf_clean_survivors`, baseline `yf_clean_pit`: 4 `universe_filter` issues linked to the 10 FRCB pairs,
**10 verdict changes** (`not_in_universe` → `same_sector`). Shown on the dashboard as Impact analysis → Survivorship
(preset `survivorship`).

## Reproduce

```bash
X="docker compose -f infra/docker-compose.yml exec -T airflow-scheduler"
$X python experiments/scenarios/report.py survivorship
$X python experiments/scenarios/survivorship/whatif.py
```

Data: team snapshot `data-2026-12-04`.

## Remaining verification

- Verify same-pair, same-parameter trading metrics where available; BAC:FRCB has no paired backtests.
- Independently verify the source coverage counts and the reported PostgreSQL detection and impact IDs,
  dates, actions, and run provenance against the originating environment.
- Review the storyline with the team before closing issue #53. The earlier BAC:FRCB prototype Sharpe reversal
  in `docs/demo_storyline.md` was not reproduced in the recorded 2024 experiment.
