# Curated layer contract (Gold)

| | |
|---|---|
| Issue | #22 |
| Status | **Approved by C (Maggie), 2026-10-22** (warehouse load: #44). D (producer: #39–#43, #68) approves through the review of the sign-off PR. |
| Input | [staging.md](staging.md) — `processed/prices/` of the same variant, column `adj_close` |
| Location | `s3://lake/curated/` |
| Format | Parquet, snappy |

## Rules

1. Every table carries **`variant_id`** and **`run_id`**. Jobs take `--variant` and only read staging rows
   of that variant.
2. **Every pair gets a funnel row**, also the rejected ones, with the stage reached and why it stopped.
   Without this the verdict changes between variants are invisible (prototype: 5 of 37 pairs changed stage
   between raw and split-adjusted data).
3. Paths are `curated/<table>/variant_id=<id>/window=<start>_<end>[__<output-set>]/`. A run overwrites only
   that window/output-set directory. Formation outputs use the formation window; signals and backtests use
   the test window. Optional output-set suffixes keep a single parameter set separate from a full parameter
   grid. The warehouse loader replaces the corresponding variant/window grain, including clearing a window
   when its Parquet output is empty (#44). Different windows and variants are preserved.
4. Prices used everywhere below = staging `adj_close` of the variant.

## Keys and conventions

| Name | Definition |
|---|---|
| `ticker` | staging `ticker` — after ticker mapping when the variant has it on, so one ticker = one continuous security |
| Pair order | `ticker_a < ticker_b` (plain string comparison) |
| `pair_id` | `ticker_a || ':' || ticker_b`, e.g. `AMD:AVGO`. `:` never appears in a ticker (`-`, `.` can: `BRK-B`) |
| Formation window | `[formation_start, formation_end]` — screening and hedge ratio are fitted here |
| Test window | `[test_start, test_end]`, starts the trading day after `formation_end` — signals and backtest |
| `param_set_id` | `lb<lookback>_in<entry_z>_out<exit_z>`, e.g. `lb60_in2.0_out0.5` (default) |
| Spread | `ln(price_a) − hedge_ratio · ln(price_b)` (log prices, so the hedge ratio does not depend on price level) |

## `curated/pair_funnel/`

One row per **`(variant_id, pair_id, formation_end)`** — all same-sector pairs, rejected or not.

| Column | Type | Null? | Meaning |
|---|---|---|---|
| `variant_id` | STRING | no | |
| `run_id` | STRING | no | |
| `pair_id` | STRING | no | |
| `ticker_a`, `ticker_b` | STRING | no | |
| `sector` | STRING | no | shared sector (pairs are only formed within a sector) |
| `formation_start`, `formation_end` | DATE | no | |
| `n_obs` | INT | no | days where both tickers have a price in the formation window |
| `stage_reached` | STRING | no | `same_sector` → `correlated` → `cointegrated` → `traded` (last stage passed) |
| `reject_reason` | STRING | yes | code below; null when `stage_reached = traded` |
| `reject_detail` | STRING | yes | readable, e.g. `corr 0.29 < 0.50`, `coint p 0.444 ≥ 0.05` |
| `corr` | DOUBLE | yes | Pearson correlation of daily `ret_1d` in the formation window |
| `coint_pvalue` | DOUBLE | yes | Engle-Granger p-value (`statsmodels.tsa.stattools.coint`) on log prices |
| `corr_threshold` | DOUBLE | no | threshold used (default 0.8 for the full universe, configurable) |
| `coint_threshold` | DOUBLE | no | default 0.05 |

`reject_reason` codes:

| Code | Stage it stopped at | When |
|---|---|---|
| `insufficient_history` | `same_sector` | `n_obs` < 250, or a ticker is inactive in the window (delisted / not yet listed) |
| `corr_below_threshold` | `same_sector` | `corr < corr_threshold` |
| `coint_pvalue_above_threshold` | `correlated` | `coint_pvalue ≥ coint_threshold` |
| `no_signal` | `cointegrated` | no entry signal in the test window with the default `param_set_id` |

## `curated/pair_stats/`

One row per **`(variant_id, pair_id, formation_end)`** for pairs that passed cointegration (#40).

| Column | Type | Null? | Meaning |
|---|---|---|---|
| `variant_id`, `run_id`, `pair_id`, `ticker_a`, `ticker_b` | STRING | no | |
| `formation_start`, `formation_end` | DATE | no | |
| `n_obs` | INT | no | |
| `corr` | DOUBLE | no | |
| `hedge_ratio` | DOUBLE | no | OLS slope of `ln(price_a)` on `ln(price_b)` |
| `intercept` | DOUBLE | no | OLS intercept |
| `coint_pvalue` | DOUBLE | no | |
| `half_life` | DOUBLE | yes | days, from AR(1) on the spread; null if not mean-reverting |
| `spread_mean`, `spread_std` | DOUBLE | no | over the formation window |

## `curated/signals/`

One row per **`(variant_id, pair_id, param_set_id, trade_date)`** in the test window, for every pair in
`pair_stats` (#42).

| Column | Type | Null? | Meaning |
|---|---|---|---|
| `variant_id`, `run_id`, `pair_id`, `param_set_id` | STRING | no | |
| `trade_date` | DATE | no | |
| `price_a`, `price_b` | DOUBLE | no | `adj_close` of the variant |
| `spread` | DOUBLE | no | see conventions |
| `spread_mean`, `spread_std` | DOUBLE | yes | rolling over `lookback` days; null during warm-up |
| `zscore` | DOUBLE | yes | `(spread − spread_mean) / spread_std` |
| `signal` | STRING | no | `LONG_SPREAD` (z < −entry), `SHORT_SPREAD` (z > entry), `EXIT` (\|z\| < exit), `HOLD` otherwise |
| `position` | TINYINT | no | position held **at the close** of `trade_date`: +1 long spread, −1 short spread, 0 flat |

The P&L of day *t* uses `position` of day *t−1* (no look-ahead).

## `curated/backtest/`

One row per **`(variant_id, pair_id, param_set_id, test_start)`** (#43). Grid: `lookback ∈ {30, 60, 90}`,
`entry_z ∈ {1.5, 2.0, 2.5}`, `exit_z ∈ {0, 0.5}`.

| Column | Type | Null? | Meaning |
|---|---|---|---|
| `variant_id`, `run_id`, `pair_id`, `param_set_id` | STRING | no | |
| `lookback` | INT | no | |
| `entry_z`, `exit_z` | DOUBLE | no | |
| `test_start`, `test_end` | DATE | no | |
| `n_days` | INT | no | trading days in the test window |
| `n_trades` | INT | no | number of entries |
| `days_in_market` | INT | no | |
| `total_return` | DOUBLE | no | compounded; daily P&L = `position(t−1) · (ret_a − hedge_ratio · ret_b) / (1 + abs(hedge_ratio))` |
| `sharpe` | DOUBLE | yes | `mean / std × √252` of daily P&L; null if std = 0 |
| `max_drawdown` | DOUBLE | no | ≤ 0 |
| `worst_day` | DOUBLE | no | lowest daily P&L — catches the "Sharpe looks fine, pair blew up" case (FRCB, prototype) |

## Checks at this layer

| Check | Severity | Action |
|---|---|---|
| `unique_key` per table on the grain above | critical | block |
| `pair_order` (`ticker_a < ticker_b`) | critical | block |
| `funnel_complete` — every same-sector pair of the variant has a funnel row | major | block |
| `reject_reason` null ⇔ `stage_reached = traded` | major | block |
| `worst_day > −1` (a pair cannot lose more than 100 % in a day) | major | warn + logged as DQ issue on both tickers |

## Change log

| Date | Change |
|---|---|
| 2026-10-09 | First draft from prototype findings (#66). Spread uses log prices (prototype); #42 text says price levels — D to confirm. |
| 2026-10-22 | Sign-off by C (warehouse): grains and keys match `fact_pair_funnel`, `fact_pair_stats`, `fact_signal`, `fact_backtest_result` in [warehouse.md](warehouse.md); inputs re-checked against the approved staging contract (#21). Open for D: log-price spread vs. #42's price-level spread. |
