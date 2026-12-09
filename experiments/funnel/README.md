# Pair-count funnel per variant (#41) and verdict flips (#68)

`python experiments/funnel/funnel.py` (from the warehouse; `results/counts.csv`, `results/chart.svg`,
`../variants/verdict_flips.csv`, `../variants/metrics_by_variant.csv`).

Formation 2022-01-03 → 2023-12-29, dev universe (`config/universe_dev.csv`), gates: same sector → return correlation
≥ 0.8 (≥ 250 observations) → Engle-Granger p < 0.05 → traded (test 2024, default parameters).

| Variant | Tickers with prices | All pairs | Same sector (screened) | Correlated | Cointegrated | Traded |
|---|---:|---:|---:|---:|---:|---:|
| `yf_raw_survivors` | 182 | 16,471 | 7,974 | 156 | 25 | 25 |
| `yf_splitadj_survivors` | 182 | 16,471 | 7,974 | 160 | 26 | 26 |
| `yf_clean_survivors` | 182 | 16,471 | 7,974 | 160 | 26 | 26 |
| `yf_clean_pit` | 183 | 16,653 | 7,984 | 160 | 26 | 26 |
| `tiingo_clean_survivors` | 182 | 16,471 | 8,034 | 160 | 26 | 26 |
| `tiingo_clean_pit` | 185 | 17,020 | 8,067 | 161 | 26 | 26 |

Every cointegrated pair is traded (has signals and a backtest), as the curated contract requires.

![Funnel per variant](results/chart.svg)

The snapshot export [`stage_counts.csv`](stage_counts.csv) and its [stacked chart](funnel.svg) show counts by
**last stage reached**, rather than cumulative gate counts as in the table above. A `correlated` row may have
failed cointegration. These counts are not screening runtime measurements.

## Verdict flips across variants (#68)

[`../variants/verdict_flips.csv`](../variants/verdict_flips.csv): **205 pairs** reach a different last stage in at
least one variant (one column per variant; `not_in_universe` = no funnel row there). They feed the scenarios
([../scenarios/](../scenarios/README.md)): FRCB / SIVB / SBNY pairs (point-in-time only), NBIS pairs (Tiingo only),
EMA pairs (yfinance only), and the SRE / EXC pairs that only pass correlation once splits and spin-offs are adjusted.
The separate [baseline comparisons](../variants/verdict_flips_vs_yf_clean_pit.csv) contain 403 pair-variant
differences against `yf_clean_pit`, including reject reasons and available backtest metrics.

## Per-variant backtest metrics (#43)

[`../variants/metrics_by_variant.csv`](../variants/metrics_by_variant.csv): one row per variant × parameter set
(6 × 18 = 108), aggregated over all traded pairs (not a top-pairs ranking). Default parameters (`lb60_in2.0_out0.5`),
test year 2024:

| Variant | Pairs | Trades | Mean return | Median Sharpe | Share profitable | Mean max drawdown |
|---|---:|---:|---:|---:|---:|---:|
| `yf_raw_survivors` | 25 | 86 | −2.83% | −0.45 | 36.0% | −6.97% |
| `yf_splitadj_survivors`, `yf_clean_*`, `tiingo_clean_*` | 26 | 90 | −2.72% | −0.42 | 34.6% | −7.02% |

All five adjusted variants produce the same traded book, so their metrics are identical. Only raw prices differ, by
one pair. The out-of-sample strategy loses money on average in 2024. That is a finding about the strategy, not the data.

## Runtime and counts of one run (#39)

See [runtime.md](runtime.md).
