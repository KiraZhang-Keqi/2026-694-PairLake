# Staging layer contract (Silver)

| | |
|---|---|
| Issue | #21 |
| Status | **Draft — needs approval from B** (producer: #29, #30, #31) **and D** (consumer: #39–#43) |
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
4. Writes overwrite whole partitions (`variant_id`, `dt`), so re-running a day is idempotent.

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
| `<src2>_clean_survivors` | second source (#18) | clean | survivors | source disagreement (#73) |

The last row is named once #18 picks the second source (Stooq CSV is blocked, see [raw.md](raw.md)).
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
| `ret_1d` | DOUBLE | yes | `adj_close / lag(adj_close) − 1` over `ticker ORDER BY trade_date`; null on a ticker's first row |
| `is_filled` | BOOLEAN | no | true if the row was created by the gap policy |
| `variant_id` | STRING | no | partition value repeated as a column |
| `run_id` | STRING | no | FK → `meta.pipeline_runs.run_id` |

Columns not carried from raw: `adj_close` of the source (dividend-adjusted) stays in raw; `dividends` and
`stock_splits` live in `raw/corporate_actions/`.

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

### Missing days

Trading calendar = NYSE (`processed/calendar/`, #31). A **gap** is a calendar day between a ticker's
first and last row (or `delist_date`) with no row.

| `gap_policy` | Behaviour |
|---|---|
| `none` | leave the day missing; `ret_1d` on the next row spans the gap |
| `ffill_1` | fill gaps of **1** day: copy previous `close`/`adj_close` into `open/high/low/close`, `volume = 0`, `is_filled = true`, `ret_1d = 0`; longer gaps stay missing |
| `ffill_<n>` | same, up to `n` days (decided in #55) |

Every gap — filled or not — is logged as one DQ issue `(ticker, date_from, date_to)` so #69 can trace it
to pairs. Days before a ticker's first row (late IPO) are not gaps.

### Universe filter

* `survivors`: keep tickers on the latest `raw/securities` snapshot that are not `is_delisted`.
* `pit`: keep all tickers; rows with `trade_date > delist_date` go to quarantine with
  `reason = after_delist` (prototype: post-delisting OTC prices for FRCB gave Sharpe +1.7 on a pair that lost
  everything).

### Ticker mapping

With `ticker_mapping` on, `ticker` is the current symbol of the security (from `raw/ticker_changes`);
`source_ticker` keeps the original. With it off, `ticker = source_ticker`, so `FB` and `META` are two
short histories. A ticker is mapped only for dates **before** its `change_date` — a later reuse of the
old symbol (FB is an ETF since 2025-06) is never mapped.

## Quarantine

```
s3://lake/quarantine/staging/variant_id=<variant_id>/check=<check_name>/dt=YYYY-MM-DD/part-*.parquet
```

`dt` = run date. Columns: every staging column that could be computed (raw values otherwise) plus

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
| `schema_matches` | hard | critical | block |
| `not_null(ticker, trade_date, close)` | hard | critical | quarantine |
| `positive_price` (`open, high, low, close > 0`) | hard | critical | quarantine |
| `unique_key(variant_id, ticker, trade_date)` | hard | major | fix (keep latest `ingested_at`) |
| `high_low_consistent` (`low ≤ open, close ≤ high`) | soft | minor | warn |
| `price_jump` (no split that day) | soft | major | quarantine / warn |
| `missing_days_pct < threshold` | soft | major | warn + fill per `gap_policy` |
| `after_delist` (`pit` only) | soft | major | quarantine |

## Other staging datasets

| Dataset | Path | Grain | Producer |
|---|---|---|---|
| Trading calendar | `processed/calendar/` | one row per NYSE trading day: `trade_date DATE`, `is_trading_day BOOLEAN` | #31 |
| Big moves | `processed/flags/big_moves/variant_id=<id>/` | one row per flagged `(ticker, trade_date)`, staging columns + `split_on_day BOOLEAN` | #30 |

## Change log

| Date | Change |
|---|---|
| 2026-10-09 | First draft from prototype findings (#66) |
