# Headline scenario: a pair that looks profitable before cleaning but fails after (#76)

**Question.** Take the naive loader (unadjusted prices, no gap handling, today's tickers only) and the fully cleaned
point-in-time data. How many pairs that look profitable on the naive data stop being profitable once every fix is
applied, and which data problem is responsible?

**Short answer — measured, not assumed.** On the real dev-universe run (formation 2022–23, test 2024) the answer is
**0 of 9** profitable raw pairs at the default parameters, and **0 across all 18 parameter sets** of the grid: the 25
pairs traded on raw data are traded on clean data with *identical* backtests: no data problem the cleaning fixes
sits on any of their legs in the 2024 test year. What cleaning does change is the screening: **14 pairs change
verdict**, and one of them is traded only on clean data (CNP:SRE, rejected on raw data because SRE's 2023 split
destroys its correlation). The "profitable before, fails after" mechanism is real, and the platform catches it, but
in this window it does not reach the agreed book; it does as soon as a pair with a split leg is traded. Forced through
the signal rule, AMD:NVDA earns a Sharpe of **+0.60 on raw prices and −0.44 on adjusted prices**, all of the
difference coming from one fake day (the NVDA split, z-score −1.1 → +6.2). That pair, traced fix by fix, is the
headline demo.

## The headline pair, one fix at a time

AMD:NVDA (correlation 0.81, cointegration p 0.16: correlated, not cointegrated, so the real run stops it before
trading). Signals and P&L from the what-if in `../stock_split/whatif.py` (same rule as `spark_jobs/pair_signals.py`):

| Step | Variant | What changes for this pair | z on 2024-06-10 | Sharpe 2024 | Check that fires |
|---|---|---|---:|---:|---|
| naive loader | `yf_raw_survivors` | NVDA "falls" 89.9 % on the split day | **+6.18** | **+0.60** | `price_jump` warn, `split_not_adjusted` (#2044) |
| + split adjustment | `yf_splitadj_survivors` | the drop is gone | −1.75 | −0.44 | — (split applied; `corporate_action` fix) |
| + gap fill, quarantine | `yf_clean_survivors` | no gaps or bad prints on either leg | −1.75 | −0.44 | — |
| + point-in-time universe | `yf_clean_pit` | both legs listed throughout | −1.75 | −0.44 | — |

Verdict: on naive data a "profitable" pair (+0.60); on clean data a losing one (−0.44). The responsible issue is
traceable: `meta.dq_check_results` #2044, ticker NVDA, 2024-06-10, `split_not_adjusted`.

The reverse case is in the real book. CNP:SRE, fix by fix:

| Variant | Stage | Correlation | Coint p | Sharpe | Check / issue |
|---|---|---:|---:|---:|---|
| `yf_raw_survivors` | rejected at correlation | 0.43 | — | — | `price_jump` SRE 2023-08-22, `split_not_adjusted` (#1981) |
| `yf_splitadj_survivors` | **traded** | 0.81 | 0.009 | 0.03 | split applied |
| `yf_clean_survivors` | traded | 0.81 | 0.009 | 0.03 | — |
| `yf_clean_pit` | traded | 0.81 | 0.009 | 0.03 | — |

## Across the universe

`python experiments/scenarios/report.py hero` (`results/summary.md`):

| | Before: `yf_raw_survivors` | After: `yf_clean_pit` |
|---|---:|---:|
| Pairs screened | 7,974 | 7,984 |
| Pass correlation | 156 | 160 |
| Pass cointegration | 25 | 26 |
| Traded | 25 | 26 |
| Profitable (Sharpe > 0) | 9 | 9 + CNP:SRE |
| Avg. Sharpe of traded pairs | −0.307 | −0.294 |
| Trades | 86 | 90 |

**Profitable raw pairs that do not survive cleaning: 0 of 9 (0 %)** at `lb60_in2.0_out0.5`; over the whole grid
(3 lookbacks × 3 entry × 2 exit thresholds), 0 of the 6–16 profitable raw pairs per parameter set; mean |ΔSharpe|
of the 25 common pairs = 0.000.

The 14 verdict changes, by cause (`results/changes.csv`, causes from `meta.dq_issue_impact`):

| Cause | Pairs | Change |
|---|---:|---|
| SRE split not adjusted (2023-08-22) | 3 | CNP:SRE rejected → **traded**; AEP:SRE, NI:SRE rejected → pass correlation |
| EXC spin-off not adjusted (2022-02-02) | 1 | AEE:EXC rejected → passes correlation |
| FRCB missing from today's universe | 10 | not in universe → screened (all rejected at correlation) |

![Before/after chart](results/chart.svg)

## Detection and impact evidence

`meta.dq_issue_impact`, variant `yf_raw_survivors`, baseline `yf_clean_pit` (`results/impact.csv`):

| Check | Severity / action | Issues | Pairs touched | Verdict changed |
|---|---|---:|---:|---:|
| `price_jump` | major / warn | 9 | 574 | 13 |
| `price_jump` | minor / warn | 4 | 235 | 1 |
| `universe_filter` | minor / warn | 3 | 10 | 10 |
| `high_low_consistent` | minor / warn | 1 | 10 | 10 |

Every verdict change has at least one linked issue; the per-check detection rows (both variants) are in
`results/detection.csv`. The scenario's sub-stories, each with its own evidence: stock split
(`../stock_split/`), missing days (`../missing_days_corrupted_data/`), ticker change (`../ticker_change/`),
source disagreement (`../source_disagreement/`), survivorship (`../survivorship/`).

## What this means for the report

The platform's value in this window is that it *explains* every difference (each changed verdict traces to a logged
issue) and that it stops the split artefact before it reaches a trade, not that the clean book has a better Sharpe.
The book's average barely moves (−0.307 → −0.294). Where a data problem does sit on a traded leg (AMD:NVDA what-if,
FRCB pairs in the survivorship what-if), it decides the sign of the result.

## Reproduce

```bash
X="docker compose -f infra/docker-compose.yml exec -T airflow-scheduler"
$X python experiments/scenarios/report.py hero
$X python experiments/scenarios/stock_split/whatif.py
```

The dashboard's Summary page and Impact analysis → Headline (preset `hero`) show the same comparison.
