# Raw layer contract (Bronze)

| | |
|---|---|
| Issue | #20 |
| Status | **Approved by A/B (Kira), 2026-10-20** (producer: #26, #27, #28) |
| Consumers | B — cleaning job (#29), split adjustment (#30) |
| Location | `s3://lake/raw/` (MinIO bucket `lake`) |
| Format | Parquet, snappy |

## Rules

1. **Raw is what the source sent.** Values are never modified, rounded, filled or adjusted in raw.
2. Columns are renamed to `snake_case` and cast to the types below; nothing else is changed.
3. Only two columns are added: `source` and `ingested_at`.
4. **Raw is append-only.** A re-download writes a new `dt=` partition next to the old one; nothing is
   overwritten or deleted. Staging picks the latest ingestion per key (see [staging.md](staging.md)).
   Reason: yfinance rewrites history after every new split (prototype finding #1), so two downloads of
   the same day can legitimately differ — we keep both.
5. Rows that cannot be parsed at all (corrupt file, schema mismatch) are not written to raw; the file goes
   to `s3://lake/quarantine/raw/` and the run is logged with action `block` (see [Quarantine](#quarantine)).
6. `dt` is the **ingestion date** (UTC date of the DAG run's logical date; today's UTC date for a manual
   run), not the trade date.
7. File names inside a `dt=` partition carry the requested trade-date window, so two runs on the same
   day for different windows never overwrite each other. Re-running the **same** window on the same day
   replaces its own files with the same content (a retry is idempotent).

## Datasets

| Dataset | Path | One file per | Producer |
|---|---|---|---|
| Prices | `raw/prices/source=<source>/dt=YYYY-MM-DD/part-[<universe>[-retry<n>]-]<start>_<end>-<batch>.parquet` (the universe tag is set by the backfill only) | download batch (~50 tickers) | #26 |
| Securities | `raw/securities/source=<source>/dt=YYYY-MM-DD/part-0.parquet` | snapshot | #27 |
| Corporate actions | `raw/corporate_actions/source=<source>/dt=YYYY-MM-DD/part-<batch>.parquet` | download batch | #28 |
| Ticker changes | `raw/ticker_changes/source=manual/dt=YYYY-MM-DD/part-0.parquet` | snapshot | #27 |

`<source>` values: `yfinance`, `tiingo` (second price source, decided in #18 — see [sources.md](../sources.md)),
`sec`, `manual` (hand-curated seed files, e.g. delisted banks). Stooq was dropped: its CSV endpoint returns a
JavaScript challenge instead of data (prototype finding #3).

## `raw/prices/`

| Column | Type | Null? | Meaning |
|---|---|---|---|
| `ticker` | STRING | no | symbol as requested from the source, upper case (`BRK-B` style for yfinance) |
| `trade_date` | DATE | no | exchange trading date (not a timestamp) |
| `open` | DOUBLE | yes | as delivered |
| `high` | DOUBLE | yes | as delivered |
| `low` | DOUBLE | yes | as delivered |
| `close` | DOUBLE | yes | as delivered — **see price basis below** |
| `adj_close` | DOUBLE | yes | source's own adjusted close (splits + dividends for yfinance), as delivered |
| `volume` | BIGINT | yes | as delivered |
| `dividends` | DOUBLE | yes | cash dividend with ex-date = `trade_date` (0 if none); yfinance `Dividends` |
| `stock_splits` | DOUBLE | yes | split ratio new/old with ex-date = `trade_date` (0 if none); yfinance `Stock Splits` |
| `source` | STRING | no | partition value repeated as a column |
| `ingested_at` | TIMESTAMP (UTC) | no | when this batch was downloaded |

Nulls are allowed in raw on purpose: rows with a null or non-positive price are moved to quarantine in
staging (#29) with a reason, never dropped silently.

### Price basis per source

The unadjusted close and the source's adjusted close are stored side by side. **What `close` means depends on the source:**

| Source | `close` is | `adj_close` is | Unadjusted price |
|---|---|---|---|
| yfinance (`auto_adjust=False, actions=True`) | **split-adjusted as of `ingested_at`** | split- and dividend-adjusted | rebuilt in staging: `close × split_factor` |
| tiingo (`/tiingo/daily/<ticker>/prices`) | **unadjusted** (the traded price) | split- and dividend-adjusted (`adjClose`) | `raw.close` |

yfinance does not deliver true unadjusted prices: NVDA on 2024-06-07 comes back as `close = 120.89`; the
real close was $1,208.88. Volume is split-adjusted the same way. This is a property of the source, so it
lives in this table and in `meta.dataset_registry`, not as a column on every row.

`<start>_<end>` are the requested window as `YYYYMMDD` (e.g. `part-20220101_20241231-003.parquet`),
`<batch>` is the zero-padded batch number.

Mapping from yfinance (`yf.download(..., group_by="ticker")` → long format):
`Open→open, High→high, Low→low, Close→close, Adj Close→adj_close, Volume→volume, Dividends→dividends,
Stock Splits→stock_splits`.

Mapping from Tiingo: `open, high, low, close, volume` as named, `adjClose→adj_close`, `divCash→dividends`,
`splitFactor→stock_splits` with `1.0 → 0` (no split that day). Rows where every price column is NaN (ticker did not trade / not listed) are
not written.

## `raw/securities/`

One snapshot of the security list per ingestion. Ticker changes are found by comparing snapshots and from
the `manual` seed; they are not modelled here (that is `dim_security` SCD2, #34).

| Column | Type | Null? | Meaning |
|---|---|---|---|
| `ticker` | STRING | no | symbol on the snapshot date |
| `cik` | BIGINT | yes | SEC CIK; null for issuers that filed with the FDIC (e.g. First Republic, Signature Bank) |
| `name` | STRING | no | company name as delivered |
| `exchange` | STRING | yes | `NYSE`, `Nasdaq`, `OTC`, … as delivered; `delisted` in the manual seed |
| `sic` | INT | yes | SIC code from `data.sec.gov/submissions/CIK##########.json` |
| `sic_description` | STRING | yes | as delivered |
| `is_delisted` | BOOLEAN | no | true if the source marks the security as no longer listed |
| `delist_date` | DATE | yes | last trading day on the primary exchange |
| `successor_ticker` | STRING | yes | symbol the security trades under afterwards (e.g. `FRC → FRCB` OTC), if known |
| `source` | STRING | no | `sec`, `manual`, or the delisted-list source from #18 |
| `ingested_at` | TIMESTAMP (UTC) | no | |

The `manual` seed (`config/` CSV, loaded as-is) covers what no free source gives us, e.g.

| ticker | name | is_delisted | delist_date | successor_ticker |
|---|---|---|---|---|
| FRC | First Republic Bank | true | 2023-04-28 | FRCB |
| SIVB | SVB Financial Group | true | 2023-03-09 | |
| SBNY | Signature Bank | true | 2023-03-10 | |

`delist_date` is the **last day with a real trade** on the primary exchange, not the suspension date.
First Republic: the NYSE suspended `FRC` on 2023-05-01; yfinance (`FRCB`) shows 2023-05-01 and 2023-05-02
as stale rows (close 3.51 = 2023-04-28 close, volume 0) and OTC trading from 2023-05-03.

A price series can live under the **successor** symbol (yfinance serves First Republic's whole history,
2015 onwards, as `FRCB`). Staging therefore matches delisting information on `ticker` **or**
`successor_ticker` (see [staging.md](staging.md#universe-filter)).

When the SEC snapshot and the manual seed both have a ticker, staging uses the manual row (it exists
because the SEC list is wrong or silent for that security).

Ticker changes go in a second seed with columns `old_ticker, new_ticker, change_date, cik`
(e.g. `FB, META, 2022-06-09, 1326801`), loaded as-is to `raw/ticker_changes/source=manual/dt=.../`.
`dim_security` (#34) uses it to keep one `security_id` across the change. Note that `FB` is now reused by
an unrelated ETF (prototype finding #8), so a ticker alone never identifies a security.

## `raw/corporate_actions/`

| Column | Type | Null? | Meaning |
|---|---|---|---|
| `ticker` | STRING | no | |
| `ex_date` | DATE | no | first trading day on the new basis |
| `action_type` | STRING | no | `split` or `dividend` |
| `value` | DOUBLE | no | split: ratio new/old (NVDA 2024-06-10 → `10.0`; reverse split 1:10 → `0.1`); dividend: cash per share |
| `source` | STRING | no | |
| `ingested_at` | TIMESTAMP (UTC) | no | |

For yfinance these come from `Ticker.splits` / `Ticker.dividends` (or the non-zero `stock_splits` /
`dividends` rows of the price download).

Corporate actions are pulled for the **whole history of each ticker**, not only the requested price
window: yfinance's `close` for 2022 is adjusted for every split up to the download day (e.g. a 2024
split changes 2022 prices), so staging needs every split after the window too. Spot checks for #28: NVDA 10.0 on 2024-06-10, AAPL 4.0 on
2020-08-31, TSLA 3.0 on 2022-08-25.

## Quarantine

Files or rows rejected at the raw boundary go to

```
s3://lake/quarantine/raw/<dataset>/source=<source>/dt=YYYY-MM-DD/<check_name>/
```

with the original payload (file as received, or rows with the raw columns) plus `dq_check`, `dq_reason`,
`run_id`. The matching row in `meta.dq_check_results` holds the severity and action
(see [warehouse.md](warehouse.md#meta-schema-postgresql)).

## Checks at this layer (owner B, framework #25)

| Check | Severity | Action |
|---|---|---|
| `schema_matches` (column names + types above) | critical | block |
| `not_null(ticker, trade_date)` | critical | quarantine |
| `row_count_gt(0)` per batch | major | block |
| `failed_tickers_pct < 2%` per run | minor | warn |

## Change log

| Date | Change |
|---|---|
| 2026-10-09 | First draft from prototype findings (#66) |
| 2026-10-20 | Second price source = `tiingo` (#18): unadjusted `close`, mapping added. |
| 2026-10-20 | Approved by A/B (Kira). Price file names carry the trade-date window (rule 7) so same-day runs never overwrite each other; corporate actions cover full ticker history; `delist_date` = last real trade (FRC verified 2023-04-28); delisting info matched on `ticker` or `successor_ticker`; manual seed overrides SEC rows. |
