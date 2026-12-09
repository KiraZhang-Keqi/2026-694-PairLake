# Platform-value scenarios

Each scenario follows the same arc: a real (or injected) data problem → the check that detects it → the automatic
action → the research conclusion before and after, on the same pairs, code and parameters. The before/after variants
are the presets in [`config/scenarios.yml`](../../config/scenarios.yml), the same ones the dashboard's Impact
analysis page shows. `make scenario-report S=<id>` regenerates a scenario's `results/` from the warehouse.

| Scenario | Issue | Before → after | Headline result | Folder |
|---|---|---|---|---|
| Stock split | #72 | `yf_raw_survivors` → `yf_splitadj_survivors` | SRE split flips CNP:SRE to traded; what-if AMD:NVDA +0.60 → −0.44 Sharpe | [stock_split/](stock_split/) |
| Source disagreement | #73 | `tiingo_clean_survivors` → `yf_clean_survivors` | 12 issues on 6 tickers (NBIS frozen price); identical traded book | [source_disagreement/](source_disagreement/) |
| Missing days / corrupted data | #74 | `yf_splitadj_survivors` → `yf_clean_survivors` | injected faults, detection and impact | [missing_days_corrupted_data/](missing_days_corrupted_data/) |
| Ticker change FB → META | #75 | `yf_splitadj_survivors` → `yf_clean_survivors` | 111 META pairs rejected for short history without the mapping | [ticker_change/](ticker_change/) |
| Survivorship bias | #53 | `yf_clean_survivors` → `yf_clean_pit` | delisted banks: coverage 1 of 3 (yfinance) vs. 3 of 3 (Tiingo); FRCB pairs lose ~3 log units if traded through 2023 | [survivorship/](survivorship/) |
| Profitable before cleaning, fails after | #76 | `yf_raw_survivors` → `yf_clean_pit` | 0 of 9 profitable raw pairs fail in the real book; 14 verdict changes, each traced to an issue | [profitable_before_cleaning/](profitable_before_cleaning/) |

Related: gap-fill policies on injected gaps ([../gap_policy/](../gap_policy/), #55) and the cross-source check
[`dq/source_check.py`](../../dq/source_check.py).
