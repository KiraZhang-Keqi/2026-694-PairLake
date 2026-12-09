# Gap distribution + fill policy (#55)

**Question.** How often are trading days missing, and which way of handling a gap (leave it, forward-fill it,
or exclude the affected window) does least damage to the z-scores and to the pair verdicts?

**Short answer.**
1. **Real gaps are rare.** yfinance, 2022–2024: 0 missing days in the variants without gap filling. The clean
   variants show 79 missing days on 40 of 1,159 tickers (max 0.8 % of a ticker's days, 99th percentile 0.27 %);
   all are created by the pipeline itself, when a quarantined price jump leaves a hole (75 of them are then filled
   by `ffill_1`). Tiingo has one real long gap: NBIS, 111 days in 2024 (14.9 %), the end of its trading halt.
   The 182 dev-universe tickers the pairs run on have **no gap at all** in 2022–24.
2. **On injected gaps, leaving the day missing (`none`) beats forward-filling** on verdicts at every gap rate
   (31 vs. 54 of 160 correlated pairs change verdict at 1 % missing days; 100 vs. 143 at 5 %). A forward-filled day
   is a zero return on one leg and a catch-up return the next day: two asynchronous moves that cut the return
   correlation more than one multi-day return does. Forward-filling gives the smaller z-score error on the pairs
   that stay traded, but it loses more of them (9 vs. 6 of 26 at 1 %).
3. **Excluding the affected window** keeps the z-score almost exact where it exists (mean |Δz| 0.005 vs. 0.033 at
   1 %), at the price of no signal for 60 days after every gap (≈ 2,400 lost signal days at 1 %), and it excludes
   most pairs once gaps reach the exclusion threshold (130 of 160 at 5 %).
4. **Policy for this project:** keep `ffill_1` in the clean profile. Every real gap in the data is a single day
   created by a quarantine; filling that one day keeps the series continuous and changes no verdict (the clean
   and split-adjusted variants trade the same 26 pairs with the same Sharpe). Longer gaps stay missing (`none`),
   which the injected test shows is the better choice for multi-day holes, and they are logged as `missing_days`
   issues so their impact on pairs is traceable (#69).

## 1. Distribution (real data)

`results/distribution.csv`: missing NYSE trading days per ticker between its first and last row, 2022-01-03 →
2024-12-31 (`is_filled` rows count as missing).

| Variant | Tickers | With gaps | Missing days | Filled rows | Max % | 99th pct % |
|---|---:|---:|---:|---:|---:|---:|
| `yf_raw_survivors`, `yf_splitadj_survivors` (gap_policy `none`) | 1,159 | 0 | 0 | 0 | 0 | 0 |
| `yf_clean_survivors` (`ffill_1`) | 1,159 | 40 | 79 | 75 | 0.80 | 0.27 |
| `yf_clean_pit` | 1,160 | 40 | 79 | 75 | 0.80 | 0.27 |
| `tiingo_clean_survivors` | 187 | 1 | 112 | 1 | 14.87 | 0 |

![Missing days per ticker](results/distribution.svg)

`results/gap_lengths.csv`, logged `missing_days` issues by length: 177 one-day gaps fixed in `yf_clean_survivors`
(quarantined jumps, filled), 5 two-day and 1 four-day gap left as `warn` (longer than `ffill_1`); Tiingo: 10
one-day gaps fixed, NBIS's 111-day gap warned. The 187 four-day issues of `yf_raw_survivors` are from a daily DAG
run on 2026-12-02 (days 2026-11-25 → 12-01 not yet ingested), outside the research window.

Every gap the clean profile creates comes from its own quarantine: a jump > 40 % with no split and no second-source
confirmation is removed (staging contract), and the hole is filled. So the gap rate is a function of the
`price_jump` rule, not of the vendor.

## 2. Three policies on injected gaps

The dev-universe data has no gaps, so `run.py` injects them: from the gap-free `yf_clean_survivors` prices it
removes 1 %, 3 % or 5 % of every ticker's trading days in runs of 1–3 days (seed 55), and rebuilds the 160 pairs that
pass the correlation gate on clean data with the production definitions (return correlation ≥ 0.8 on per-ticker
`ret_1d`, ≥ 250 observations, Engle-Granger p < 0.05 on log prices, 60-day z, entry 2 / exit 0.5). With no gaps
injected all three policies reproduce the production run exactly (26 traded, 0 verdict changes).

| Missing days | Policy | Traded (truth 26) | Verdict changes (of 160) | Lost trades | New trades | Excluded | Mean \|Δz\| | Max \|Δz\| | Null z-days | Position days changed |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 % | drop (`none`) | 21 | **31** | 6 | 1 | 0 | 0.033 | 0.73 | 0 | 164 |
| 1 % | ffill | 18 | 54 | 9 | 1 | 0 | 0.028 | 2.01 | 0 | 69 |
| 1 % | exclude | 21 | 36 | 6 | 1 | 0 | **0.005** | 0.06 | 2,377 | 1,269 |
| 3 % | drop (`none`) | 15 | **62** | 11 | 0 | 0 | 0.087 | 1.08 | 0 | 243 |
| 3 % | ffill | 7 | 110 | 20 | 1 | 0 | 0.076 | 4.81 | 0 | 63 |
| 3 % | exclude | 15 | 69 | 11 | 0 | 0 | **0.007** | 0.04 | 3,251 | 1,515 |
| 5 % | drop (`none`) | 10 | **100** | 17 | 1 | 0 | 0.107 | 0.84 | 0 | 205 |
| 5 % | ffill | 3 | 143 | 23 | 0 | 0 | 0.063 | 2.50 | 0 | 38 |
| 5 % | exclude | 1 | 147 | 25 | 0 | 130 | 0.023 | 0.03 | 213 | 58 |

z-score columns compare only pairs traded both with and without gaps; "position days changed" counts test days
whose position differs from the truth (for `exclude` mostly days with no signal).

![Policies](results/chart.svg)

**Reading it.** Gaps hurt screening far more than signals: even 1 % missing days removes 6 of 26 traded pairs under
the best policy, because correlation over 500 days is sensitive to a handful of misaligned returns, while the
z-scores of surviving pairs move by 0.03 on average. Forward-filling is worst for screening (it creates two
misaligned days per gap); excluding windows is best for the z-score but trades less. These are effects of
*injected* gaps far above the real rate (≤ 0.8 % per ticker, ~0 in the dev universe); they show why the gap check
matters if a source degrades, not a problem in today's data.

## Reproduce

```bash
docker compose -f infra/docker-compose.yml exec -T airflow-scheduler python experiments/gaps/run.py
```

Runs in about a minute on the warehouse (`results/summary.md` has every table). Data: team snapshot
`data-2026-12-04`.
