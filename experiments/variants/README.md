# Variant Verdict Differences — Issues #42 and #68

These results compare pair screening outcomes against `yf_clean_pit` using the existing DuckDB warehouse.

| Comparison variant | Different funnel stages |
|---|---:|
| `tiingo_clean_pit` | 191 |
| `tiingo_clean_survivors` | 178 |
| `yf_clean_survivors` | 10 |
| `yf_raw_survivors` | 14 |
| `yf_splitadj_survivors` | 10 |

**Total pair-variant stage differences:** 403.

[`verdict_flips_vs_yf_clean_pit.csv`](verdict_flips_vs_yf_clean_pit.csv) contains these pair-level records.
The same pair may occur in multiple comparisons. [`verdict_flips.csv`](verdict_flips.csv) instead contains
205 distinct pairs with one stage column per variant, as produced by `experiments/funnel/funnel.py`.

Missing pairs are labeled `not_in_universe`. A screening-stage difference does not establish a profitability reversal; return and Sharpe values may be unavailable.
