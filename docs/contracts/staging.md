# Staging layer contract (Silver)

| | |
|---|---|
| Issue | #21 |
| Status | **Approved by A/B (Kira), 2026-10-20** (producer: #29, #30, #31). D (consumer: #39–#43) approves through the review of the sign-off PR. |
| Input | [raw.md](raw.md) |
| Location | `s3://lake/processed/` |
| Format | Parquet, snappy, sorted by `(ticker, trade_date)` within each file |

## Rules

1. **One output per data variant.** Every job takes `--variant <variant_id>` and writes only under
   `variant_id=<variant_id>/`. Every row carries `variant_id` and `run_id`.
2. **Nothing is dropped silently.** A row removed by a check goes to quarantine with a reason and is
   logged in `meta.dq_check_results`.
3. **`close` is always the real traded price** (unadjusted), whatever the source delivered. The variant
   decides only what goes into `adj_close` (and therefore `ret_1d`).
4. Writes overwrite whole partitions (`variant_id`, `dt`), so re-running a day is idempotent. Partitions of the
   run's window that the new output no longer contains are removed (output, flags and quarantine), unless the run
   read no rows at all.

## Jobs

The price pipeline is **three jobs**, run in this order per variant. Each one takes
`--variant <variant_id>` and `--start/--end` (or `--date`), writes `variant_id` + `run_id` on every row and
logs one `meta.pipeline_runs` row.

| Order | Job | Reads | Writes | Issue |
|---|---|---|---|---|
| 0 | `spark_jobs/trading_calendar.py build` (variant-independent, once) | `pandas_market_calendars` | `processed/calendar/` | #31 |
| 1 | `spark_jobs/clean_prices.py` | `raw/prices/source=<variant source>/` | `processed/prices_clean/` + quarantine | #29 |
| 2 | `spark_jobs/adjust_prices.py` | `processed/prices_clean/`, `raw/corporate_actions/`, `raw/securities/`, `raw/ticker_changes/`, `processed/calendar/` | `processed/prices/`, `processed/flags/big_moves/` + quarantine | #30 |
| 3 | `spark_jobs/trading_calendar.py check` | `processed/prices/`, `processed/calendar/` | `meta.dq_check_results` (one row per gap) | #31 |

Why two price jobs instead of one: cleaning (hard checks on the source's own values) and adjustment
(variant profile) fail for different reasons and are re-run independently; the intermediate
`processed/prices_clean/` lets #30 be re-run without re-reading raw. Consumers read only
`processed/prices/`.

A job asked for `[start, end]` reads the ticker's previous row before `start` too, so `ret_1d` and the
gap policy are correct on the first day of the window. It writes `[start, end]`; with `ffill_<n>`, `adjust_prices`
also rewrites the `n` trading days before `start`, because a gap is only known to be over (and at most `n` days
long) when the next row arrives. So a daily run for day *t* can add filled rows on *t − n* … *t − 1*, and day-by-day
runs give the same output as one run over the whole window.

## Data variants

A variant = **source × cleaning profile × universe mode**. The registry is `config/variants.yml` →
`meta.data_variants` (#67). Naming: `<source>_<profile>_<universe>`.

| Profile | `split_adjust` | `gap_policy` | `ticker_mapping` | `dq_exclusions` |
|---|---|---|---|---|
| `raw` | off | `none` | off | off |
| `splitadj` | **on** | `none` | off | off |
| `clean` | on | `ffill_1` | **on** | **on** |

| Universe mode | Securities included |
|---|---|
| `survivors` | listed on the latest security snapshot only (today's list — what a naive loader sees) |
| `pit` | point-in-time: also delisted securities, each **ending at its `delist_date`** |

Initial variants:

| `variant_id` | Source | Profile | Universe | Scenario |
|---|---|---|---|---|
| `yf_raw_survivors` | yfinance | raw | survivors | split (#72), headline (#76) — "before" |
| `yf_splitadj_survivors` | yfinance | splitadj | survivors | split (#72) — "after" |
| `yf_clean_survivors` | yfinance | clean | survivors | survivorship (#53) — "before"; baseline for #74, #75 |
| `yf_clean_pit` | yfinance | clean | pit | survivorship (#53) — "after" |
| `tiingo_clean_survivors` | tiingo | clean | survivors | source disagreement (#73) |
| `tiingo_clean_pit` | tiingo | clean | pit | survivorship (#53) with delisted names yfinance lost |

Tiingo is the second source chosen in #18 ([sources.md](../sources.md)); its `close` is already unadjusted.
Scenario #74 adds variants on injected data (e.g. `yf_inject_checksoff_survivors`) through the same registry.

`dq_exclusions` controls the **soft** checks only. Hard checks (unparseable values, null key, non-positive
price) always quarantine — no variant can compute returns on them.

## `processed/prices/`

```
s3://lake/processed/prices/variant_id=<variant_id>/dt=YYYY-MM-DD/part-*.parquet
```

`dt` = `trade_date`. Primary key **`(variant_id, ticker, trade_date)`**.

| Column | Type | Null? | Meaning |
|---|---|---|---|
| `ticker` | STRING | no | security symbol; with `ticker_mapping` on, the **current** symbol of the security (FB rows → `META`) |
| `source_ticker` | STRING | no | symbol as found in raw (audit trail for the ticker-change scenario #75) |
| `trade_date` | DATE | no | |
| `open` | DOUBLE | no | unadjusted |
| `high` | DOUBLE | no | unadjusted |
| `low` | DOUBLE | no | unadjusted |
| `close` | DOUBLE | no | **unadjusted** — the real traded price |
| `adj_close` | DOUBLE | no | analysis price: `close / split_factor` if `split_adjust`, else `= close` |
| `volume` | BIGINT | no | unadjusted shares; `0` on filled rows |
| `split_factor` | DOUBLE | no | cumulative split ratio of all splits **after** `trade_date` (1.0 after the last split) |
| `ret_1d` | DOUBLE | yes | `adj_close / lag(adj_close) − 1` over `ticker ORDER BY trade_date`; null on a ticker's first row and on the first real row after a quarantined `price_jump` |
| `is_filled` | BOOLEAN | no | true if the row was created by the gap policy |
| `variant_id` | STRING | no | partition value repeated as a column |
| `run_id` | STRING | no | FK → `meta.pipeline_runs.run_id` |

Columns not carried from raw: `adj_close` of the source (dividend-adjusted) stays in raw; `dividends` and
`stock_splits` live in `raw/corporate_actions/`.

### `processed/prices_clean/` (internal, job 1 → job 2)

```
s3://lake/processed/prices_clean/variant_id=<variant_id>/dt=YYYY-MM-DD/part-*.parquet
```

Raw rows after picking, casting and the hard checks, **still on the source's price basis** (for yfinance:
split-adjusted as of `ingested_at`). Columns: `ticker, trade_date, open, high, low, close, volume, source,
ingested_at, variant_id, run_id` with the types of `processed/prices/`. `dt` = `trade_date`. Not a
consumer interface — read `processed/prices/` instead.

### Picking the raw row

Raw is append-only, so one `(source, ticker, trade_date)` can appear in several `dt=` partitions. Staging
takes the row with the **latest `ingested_at`**. Exact duplicates within one ingestion are dropped and counted
(`unique_key` check, action `fix`).

### Split adjustment

Splits come from `raw/corporate_actions` (`action_type = 'split'`), latest ingestion per `(ticker, ex_date)`.

```
split_factor(t)  = Π value(s)  for every split s of the ticker with ex_date(s) > t
                   (window per ticker ordered by trade_date DESC; 1.0 if none)
```

Raw → unadjusted, depending on the source's price basis ([raw.md](raw.md#price-basis-per-source)):

| Source basis | `close` (unadjusted) |
|---|---|
| unadjusted | `raw.close` |
| split-adjusted as of `ingested_at` (yfinance) | `raw.close × split_factor_known(t)`, using only splits with `ex_date ≤ date(ingested_at)` |

The "known at ingestion" detail matters: a row downloaded before a split was not adjusted for it. Same
for `open`, `high`, `low`; `volume` is divided by the factor. Then

```
adj_close = close / split_factor     -- split_adjust on
adj_close = close                    -- split_adjust off  (raw profile: NVDA shows −90 % on 2024-06-10)
```

Check after adjustment (#30): `price_jump` — `|ret_1d| > 40 %` on a day **without** a split for that ticker →
row written to `processed/flags/big_moves/variant_id=<id>/` and logged (severity major; action `quarantine`
when `dq_exclusions` is on, `warn` otherwise). Jumps that coincide with a split are expected in the raw
profile and logged as `warn` with `reason = split_not_adjusted`.

`corporate_action` — every split or spin-off day (`raw/corporate_actions`) that did not trip the 40 % threshold, one
issue row per `(ticker, trade_date)`: `fix` when the profile adjusts splits (the adjustment is the fix), `warn` in the
raw profile. Spin-offs move the unadjusted price by less than 40 % (EXC → CEG on 2022-02-02: −26 %), so without this
check they are adjusted without a logged issue and no pair is linked to them.

**Reviewed jumps (#54).** `config/price_jump_reviews.csv` (written by `experiments/split_detection/classify.py`, editable
by hand) holds one verdict per `(ticker, trade_date)`: `real_move`, `data_error`, `missing_split` or `unconfirmed`. A
`real_move` (a second source shows the same return and no split) is kept in every profile and logged as `warn` with
`reason = confirmed_move`. Every other jump without a split is handled as above, so an unreviewed jump is still
quarantined in the clean profile. After a quarantined jump, the next real row of the ticker has `ret_1d = null`: the
return would span the removed row and repeat the jump. `adj_close` is not changed, so a level shift stays in the prices.

### Missing days

Trading calendar = NYSE (`processed/calendar/`, #31). A **gap** is a calendar day between a ticker's
first and last row (or `delist_date`) with no row.

| `gap_policy` | Behaviour |
|---|---|
| `none` | leave the day missing; `ret_1d` on the next row spans the gap |
| `ffill_1` | fill gaps of **1** day: copy previous `close`/`adj_close` into `open/high/low/close`, `volume = 0`, `is_filled = true`, `ret_1d = 0`; longer gaps stay missing |
| `ffill_<n>` | same, up to `n` days (not used: see decision below) |

**Decision (#55, [experiments/gaps/](../../experiments/gaps/README.md)):** `clean` keeps `ffill_1`, every other
profile `none`. In 2022–2024 every real gap of the yfinance data is a single day left by a quarantined price jump
(max 0.8 % of a ticker's days); filling it keeps the series continuous and changes no verdict. On injected multi-day
gaps, leaving the days missing changes fewer pair verdicts than forward-filling them (31 vs. 54 of 160 at 1 %
missing days), so longer gaps stay missing and are logged.

Every gap — filled or not — is logged as one DQ issue `(ticker, date_from, date_to)` so #69 can trace it
to pairs. Days before a ticker's first row (late IPO) are not gaps.

### Universe filter

The universe is the set of tickers that were ingested into raw (the dev or full universe file). The
filter decides which of them a variant keeps. Securities = latest `raw/securities` snapshot of `sec` and
`manual` (manual wins for the same ticker). A price ticker matches a security on `ticker` **or**
`successor_ticker` (First Republic's history is served as `FRCB`, its row is `FRC → FRCB`).

* `survivors`: drop tickers whose security is `is_delisted`. These are removed by design, not by a
  check, so they are not quarantined; the run logs one `universe_filter` row (severity minor, action
  `warn`, `detail` = dropped tickers).
* `pit`: keep all tickers; rows with `trade_date > delist_date` go to quarantine with
  `reason = after_delist` (prototype: post-delisting OTC prices for FRCB gave Sharpe +1.7 on a pair that lost
  everything).
* A ticker with no security row is kept in both modes and logged as `security_unknown` (minor, warn).

### Ticker mapping

With `ticker_mapping` on, `ticker` is the current symbol of the security (from `raw/ticker_changes`);
`source_ticker` keeps the original. With it off, `ticker = source_ticker`, so `FB` and `META` are two
short histories. A ticker is mapped only for dates **before** its `change_date` — a later reuse of the
old symbol (FB is an ETF since 2025-06) is never mapped.

yfinance already serves Meta's whole history under `META` (prototype finding #7), so on yfinance data the
mapping changes no row; it matters for any input keyed on the old symbol (another source, injected data
for #75).

## Quarantine

```
s3://lake/quarantine/staging/variant_id=<variant_id>/check=<check_name>/dt=YYYY-MM-DD/part-*.parquet
```

`dt` = `trade_date` of the quarantined row, so re-running a date range overwrites exactly the quarantine
partitions it produced (same idempotency rule as the output). Rows with a null `trade_date` are under
`dt=__HIVE_DEFAULT_PARTITION__` and belong to no window: every `clean_prices` run reports them. Columns: every staging column that could be computed (raw values otherwise) plus

| Column | Type | Meaning |
|---|---|---|
| `dq_check` | STRING | check name, e.g. `positive_price`, `after_delist`, `price_jump` |
| `dq_reason` | STRING | human-readable, e.g. `close = -1.0`, `trade_date 2023-05-02 > delist_date 2023-04-28` |
| `dq_severity` | STRING | `critical` / `major` / `minor` |
| `dq_result_id` | BIGINT | FK → `meta.dq_check_results.result_id` |
| `quarantined_at` | TIMESTAMP (UTC) | |

## Checks at this layer

| Check | Hard/soft | Severity | Action |
|---|---|---|---|
| `schema_matches` (raw columns and types, before any cast; extra columns allowed) | hard | critical | block |
| `not_null_key(ticker, trade_date, ingested_at)` (before the latest ingestion is picked) | hard | critical | quarantine |
| `not_null(ticker, trade_date, open, high, low, close, volume)` | hard | critical | quarantine |
| `positive_price` (`open, high, low, close > 0`) | hard | critical | quarantine |
| `unique_key(variant_id, ticker, trade_date)` | hard | major | fix (keep latest `ingested_at`) |
| `high_low_consistent` (`low ≤ open, close ≤ high`) | soft | minor | warn |
| `price_jump` (no split that day; one issue row per `(ticker, trade_date)`) | soft | major | quarantine / warn |
| `corporate_action` (split / spin-off day below the jump threshold; one issue row per `(ticker, trade_date)`) | soft | major | fix (adjusted profiles) / warn (raw) |
| `missing_days_pct < threshold` | soft | major | warn + fill per `gap_policy` |
| `after_delist` (`pit` only) | soft | major | quarantine |

## Other staging datasets

| Dataset | Path | Grain | Producer |
|---|---|---|---|
| Trading calendar | `processed/calendar/` | one row per **calendar** day (so `dim_date` can be filled from it): `trade_date DATE`, `is_trading_day BOOLEAN` | #31 |
| Big moves | `processed/flags/big_moves/variant_id=<id>/dt=YYYY-MM-DD/` | one row per flagged `(ticker, trade_date)`, staging columns + `split_on_day BOOLEAN`; `dt` = `trade_date` | #30 |

## Change log

| Date | Change |
|---|---|
| 2026-10-09 | First draft from prototype findings (#66) |
| 2026-10-20 | Fifth variant named `tiingo_clean_survivors` (#18 decision). |
| 2026-10-20 | Approved by A/B (Kira). Added [Jobs](#jobs) (clean → adjust, internal `processed/prices_clean/`); `not_null` covers every non-null output column; universe filter matches `successor_ticker`, survivors drop is logged not quarantined, `security_unknown`; quarantine and big-moves `dt` = `trade_date` (idempotent re-runs); calendar has one row per calendar day; note that ticker mapping is a no-op on yfinance. |
| 2026-11-24 | #30 fixes: `schema_matches` runs on the raw columns; new `not_null_key`; `price_jump` logs one issue per `(ticker, trade_date)`; `ffill_<n>` runs also rewrite the `n` trading days before `start`; stale partitions of the window are removed; job 0/3 file name corrected to `trading_calendar.py`. |
| 2026-11-25 | Sixth variant `tiingo_clean_pit`: delisted names yfinance lost, without mixing sources in one variant (handoff question 4). |
| 2026-12-04 | New check `corporate_action` (#25): split / spin-off days below the 40 % jump threshold are logged (fix when adjusted, warn in the raw profile); the split scenario (`config/scenarios.yml`) includes it. No column changes. |
