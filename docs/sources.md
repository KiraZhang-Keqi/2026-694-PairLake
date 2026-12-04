# Data sources (#18)

Which free source feeds which raw dataset, what each source's values mean, and the limits we measured.
Numbers come from [`experiments/source_survey/survey.py`](../experiments/source_survey/survey.py) (run inside the
Airflow container, 2026-10-20) unless marked otherwise.

## Decisions

| Dataset | Primary | Second / fallback | Raw path | Ingestion |
|---|---|---|---|---|
| **Prices** | yfinance `yf.download(auto_adjust=False, actions=True)` | **Tiingo** free tier (`/tiingo/daily/<ticker>/prices`), the second source for #73 and for delisted names yfinance lost | `raw/prices/source=yfinance\|tiingo/` | #26 |
| **Securities** | SEC `company_tickers_exchange.json` (today's list) | manual seed `config/securities_manual.csv` (delisted / FDIC filers) | `raw/securities/source=sec\|manual/` | #27 |
| **Point-in-time membership** (full universe, #37/#53) | [`fja05680/sp500`](https://github.com/fja05680/sp500) `sp500_ticker_start_end.csv` (MIT, updated 2026-09) | Wikipedia "S&P 500 component stocks" | not ingested yet (#37) | #37 |
| **Sectors** | SIC from SEC `data.sec.gov/submissions/CIK##########.json` → `config/sic_to_sector.csv` | yfinance `Ticker.info['sector']` only for tickers with no SIC (not used in dev: 0 needed) | column `sic` of `raw/securities` | #27 |
| **Splits / dividends** | yfinance `Ticker.actions`, full history | Tiingo `splitFactor` / `divCash` (cross-check) | `raw/corporate_actions/source=yfinance/` | #28 |
| **Ticker changes** | manual seed `config/ticker_changes.csv` | SEC `formerNames` (names only, no symbols) | `raw/ticker_changes/source=manual/` | #27 |
| **Delisted** | manual seed (dates verified against yfinance) + PIT list above | prices: Tiingo; yfinance only where the company kept trading OTC (FRCB) | `raw/securities/source=manual/` | #27 |

## Prices

### yfinance (primary)

Price basis on 20 tickers (AAPL, MSFT, NVDA, AVGO, GOOGL, META, AMZN, TSLA, AMD, INTC, QCOM, TXN, JPM, BAC,
WFC, NEE, DUK, SO, XOM, FRCB), 2019-01 → 2026-09, `auto_adjust=False, actions=True`, yfinance 1.7.0:

| Split | Ratio | Close-to-close return on the split day | If `close` were unadjusted |
|---|---|---|---|
| AAPL 2020-08-31 | 4 | +3.4 % | −75 % |
| TSLA 2020-08-31 | 5 | +12.6 % | −80 % |
| NEE 2020-10-27 | 4 | +0.2 % | −75 % |
| NVDA 2021-07-20 | 4 | −0.9 % | −75 % |
| AMZN 2022-06-06 | 20 | +2.0 % | −95 % |
| GOOGL 2022-07-18 | 20 | −2.5 % | −95 % |
| TSLA 2022-08-25 | 3 | −0.3 % | −67 % |
| NVDA 2024-06-10 | 10 | +0.7 % | −90 % |
| AVGO 2024-07-15 | 10 | +0.8 % | −90 % |

* **`close` is split-adjusted as of the download day**: 0 of 9 split days show a jump (NVDA 2024-06-07 comes back
  as 120.89; the real close was 1,208.88). Volume is scaled the same way. → confirms
  [raw.md › Price basis](contracts/raw.md#price-basis-per-source); staging rebuilds the traded price with
  `close × split_factor_known`.
* **`adj_close` also folds in dividends**: `adj_close / close` on the first day is 0.708–1.000 (median 0.846).
* **yfinance encodes spin-offs as fractional splits** (EXC 1.402 on 2022-02-02, GE 1.281 / 1.253, FLEX 1.327,
  WDC 1.323; found in #28). `close` is adjusted by them too, so staging treats them like splits.
* Dev universe 2022–2024: 136,613 rows, 190/191 tickers (#26). Terms: unofficial Yahoo endpoint, research use;
  no documented rate limit.

### Second price source: Tiingo

| Candidate | Result (2026-10-20) |
|---|---|
| Stooq CSV `stooq.com/q/d/l/?s=nvda.us&i=d` | **blocked**: HTML page with a JavaScript proof-of-work challenge, no CSV |
| Alpha Vantage free | key required; 25 requests/day; adjusted daily series is premium → 191 tickers take 8 days |
| Nasdaq Data Link (Sharadar SEP) | key required (`QEPx04`); equity prices are a paid table |
| Nasdaq.com `api.nasdaq.com/api/quote/<t>/historical` | no key, but ~4 years of history only, returned 0 rows for 2024-06, split-adjusted, undocumented API with unclear terms → not usable |
| **Tiingo free tier** | key required (free sign-up). Delivers **unadjusted** `open/high/low/close/volume` plus `adjClose` and `splitFactor`/`divCash` per day, and keeps delisted tickers → chosen |

**Tiingo price basis (API docs, confirmed on the first run, 2026-11-25):** `close` = unadjusted
traded price, `adjClose` = split- and dividend-adjusted, `splitFactor` = ratio on the ex-date (1.0 otherwise).
`ingestion/prices.py --source tiingo` maps `splitFactor = 1` to `stock_splits = 0` (raw.md: 0 if none).

**Free-tier limits** (reported by third parties: 50 requests/hour, 1,000/day, 500 unique symbols/month; no
official page found, so check `tiingo.com/account/api/usage` once the key exists). One request = one ticker, any
window. Consequences:

| Universe | Requests | Time at 50/hour | Fits the free tier? |
|---|---|---|---|
| Dev (191 tickers) | 191 | ≈ 4 h (run with `--batch-size 50 --sleep 3600`) | yes (191 < 500 symbols/month) |
| 1,000 tickers | 1,000 | ≈ 20 h | **no** (500 symbols/month) |
| Full (≈ 5,842) | 5,842 | — | **no** |

→ Tiingo is the second source **for the dev universe and for delisted names** (source-disagreement scenario #73,
SIVB/SBNY in the point-in-time variant). The full universe (#37) stays yfinance-only.

**Measured (2026-11-25, dev universe 2022–2024, `ingestion/prices.py --source tiingo`):**

| | Value |
|---|---|
| Rows | 137,789, 190 of 191 tickers (EMA: no rows in the window; yfinance has it) |
| Runtime | 18,045 s ≈ 5 h (5 batches of at most 40 tickers, 1 h sleep after each), 0 rate-limit errors |
| Prices missing or ≤ 0 | 0 |
| Splits reported | 16; close-to-close return on the split day is −17 % to −95 % raw, −5.6 % to +5.8 % after the ratio → `close` is unadjusted |
| NVDA 2024-06-10 (10:1) | 1,208.88 → 121.79 |
| Agreement with yfinance | 135,634 shared daily returns (split-adjusted) on 189 tickers: 39 differ by > 0.05 points, 27 by > 1 point, 15 of the 39 are FRCB after its delisting |

Delisted names in Tiingo: SIVB 717 rows, SBNY 753, FRCB 753. Both SIVB and SBNY carry flat, (almost) zero-volume rows after the halt and then
OTC prices (SIVB 106.04 → 0.40 on 2023-03-28), so staging must cut them at `delist_date`. SIVB's real last day is in: −60.41 % on
2023-03-09.

We paced the run at 40 tickers per hour, below the reported 50; the limit itself was not probed.

**December 2021 lookback (2026-12-04).** A download that starts on the first day of the window leaves the first `ret_1d`
empty: with Tiingo from 2022-01-03, both Tiingo variants had no return on 2022-01-03 while the yfinance variants (from 2020)
had one. Every pair correlation then used one day less, enough to flip pairs at the 0.8 gate (formation 2022: AEIS:APH
Tiingo 0.8026 vs. yfinance 0.7997, AWK:ES 0.7993 vs. 0.8008; without that day the two sources give the same value).
Fix: `--start 2021-12-01 --end 2021-12-31` for the 177 tickers listed by then (3,884 rows, raw `dt=2026-12-03` and
`dt=2026-12-04`); `adjust_prices.py` reads 30 days of lookback, so re-staging 2022 fills the return. After the rerun
0 of 7,920 shared pairs differ in stage between `tiingo_clean_survivors` and `yf_clean_survivors`.
Any new source or window needs at least one trading day before its first date.

Long paced runs: the 1 h pause between batches stops while the Mac sleeps (`caffeinate -i` does not prevent sleep on
battery with the lid closed), so keep it on power. A re-run of missing tickers on the same day and window overwrites
the earlier files (`part-<window>-000`), so give it another `--dt` / run date.

## Throughput (yfinance)

100 dev-universe tickers × 5 years (2020-01-01 → 2024-12-31), batches of 50, 2 s sleep between batches, the same
fetcher as `ingestion/prices.py`:

| | Value |
|---|---|
| Runtime | **8.6 s** (2.1 s + 2.5 s per batch + sleeps) |
| Rows | 113,300 |
| Failed tickers | 1 / 100 (1.0 %): SIVB (delisted, no data) |
| Rate-limit errors | 0 |
| Dev universe, 191 × 3 years (#26 run) | 16 s, 1 / 191 failed |

Extrapolated with the same pacing (one request per batch, so time grows with the number of tickers; more years add
rows, not requests): **1,000 tickers ≈ 1.4 min, full universe (5,842 tickers) ≈ 8.4 min** per pass. yfinance
starts returning `YFRateLimitError` under sustained bursts (not hit here); `ingestion/prices.py` retries 3× with
2 s / 4 s backoff and sleeps between batches. Plan for 2–3× the estimate on the full backfill (#37).

## Securities and sectors (SEC)

* `https://www.sec.gov/files/company_tickers_exchange.json`: current list with `cik, name, ticker, exchange`
  (≈ 10,400 rows, of which 5,842 NYSE + Nasdaq common stocks; prototype finding #4). Used instead of
  `company_tickers.json` because it also has the exchange column the raw contract needs.
* `https://data.sec.gov/submissions/CIK##########.json`: `sic`, `sicDescription`, `formerNames`.
* SEC fair-access rules: a `User-Agent` with a contact email (`SEC_USER_AGENT` in `infra/.env`, never committed),
  max 10 requests/second (`ingestion/securities.py` sleeps 0.12 s per call). Dev universe ≈ 190 calls ≈ 30 s;
  every SEC ticker (`--all-sic`) ≈ 10 min.
* **SIC → sector**: `config/sic_to_sector.csv`, contiguous ranges over SIC 0100–9999 → 12 sectors, reproducing the
  #19 rule (Technology = 3570–3579, 3600–3699, 7370–7379; Utilities = 4900–4999; banks 6020–6029 → Financials;
  3711 → Consumer Discretionary). Every ticker in `config/universe_dev.csv` gets the sector #19 assigned
  (0 mismatches). Known deviation from GICS: pipelines (SIC 4922–4924) and refuse (4953) fall into Utilities.
* SEC does not list FDIC filers (First Republic, Signature Bank) or companies that stopped filing → manual seed.

**Run 2026-11-25:** `www.sec.gov` answered our client with 403, so `ingestion/securities.py` reads files downloaded by hand in a browser
(`submissions.zip` and `company_tickers_exchange.json`, #117). Result: 10,400 SEC rows + 3 manual rows; 191 of 191 dev tickers have a sector.

## Delisted coverage

**Dev-universe delisted securities** (yfinance, 2022–2024, #27):

| Security | Last trade | Price ticker in yfinance | Rows | Usable before delist |
|---|---|---|---|---|
| First Republic (`FRC`) | 2023-04-28 | `FRCB` (whole history incl. OTC after 2023-05-03) | 753 | 332 |
| Signature Bank (`SBNY`) | 2023-03-10 | `SBNY` (OTC rows from 2024-08-15 only) | 96 | **0** |
| SVB Financial (`SIVB`) | 2023-03-09 | none | 0 | **0** |

→ **1 of 3** delisted dev-universe securities has usable pre-delisting history in yfinance.

**S&P 500 members that left the index in 2022–2024** (63 tickers from the PIT list; yfinance 2022–2024 under the
old symbol):

| | Count |
|---|---|
| Left the index 2022–2024 | 63 |
| yfinance rows under the old symbol | 28 |
| … with rows before the index exit (usable) | **26** |
| No rows under the old symbol | 35 |

The 35 are either **renames** (data now under the new symbol: FB→META, ANTM→ELV, ABC→COR, FLT→CPAY, …; need
`config/ticker_changes.csv`) or **companies that no longer exist** (acquired or failed: ATVI, TWTR, XLNX, CERN,
PXD, MRO, SIVB, FRC, …). yfinance drops the *whole* history of a company that disappears, including the years it
traded. This also happened to companies acquired **after** our window: CMA, QRVO, SEE, DAY, WBD traded through
2022–2024 but return 0 rows today. So yfinance itself is survivorship-biased, and the bias **grows over time**: a
re-download of the same window can lose tickers. This is one more reason raw is append-only (an old ingestion keeps
data the source has since deleted).

Other renames seen in yfinance: `SQ` → 0 rows, `XYZ` (Block) has the full history; `FB` now returns an unrelated
ETF from 2025-06-26 (prototype finding #8).

**Manual seed approach** (`config/securities_manual.csv`): one row per delisted security we need, with
`delist_date` = last day with a real trade (checked against volume in yfinance where data exists), `successor_ticker`
when the history lives under another symbol, and a `note` with the evidence. Staging cuts every series at
`delist_date` (`after_delist` quarantine in `pit` variants) and drops delisted securities in `survivors`
variants. For the full universe (#37) the seed is generated from the PIT list's exit dates and checked the same
way.

## How to reproduce

```bash
docker compose -f infra/docker-compose.yml exec -T airflow-scheduler \
  python - basis throughput delisted tiingo sec < experiments/source_survey/survey.py
```
