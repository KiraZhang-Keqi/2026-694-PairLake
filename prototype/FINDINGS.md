# #66 Prototype findings

Notebook: [`prototype.ipynb`](prototype.ipynb) (built from [`build_notebook.py`](build_notebook.py)).
20 tickers, 5 sectors, 37 same-sector pairs, yfinance 2019-01-02 → 2026-09-30.
Formation 2019–2022, trading 2023 → 2026-09. Run date 2026-10-09.

```bash
python3 -m venv .venv && .venv/bin/pip install -r prototype/requirements.txt
cd prototype && ../.venv/bin/jupyter nbconvert --to notebook --execute --inplace prototype.ipynb
```

## Before / after

| | raw (unadjusted) | split-adjusted | split-adj + delisted cut at delist date |
|---|---|---|---|
| Same-sector pairs | 37 | 37 | 37 |
| Pass correlation (≥ 0.5, daily returns) | **30** | **35** | 35 |
| Pass cointegration (Engle-Granger p < 0.05) | 1 | 1 | 1 |
| Traded (selected pairs) | 1 (AMD-QCOM, 14 trades) | 1 (same) | 1 (same) |
| Trades, all 37 pairs | 597 | 624 | 549 |
| Mean Sharpe, all 37 pairs | **0.21** | **0.14** | **−0.19** |
| Worst single-day pair P&L | −393 % | −393 % | −38 % |

**The dirtier the data, the better the strategy looks.** Each fix lowers the average Sharpe.

### Pairs whose verdict changes (raw → split-adjusted)

All 5 contain a ticker with a split; no pair without a split changed at all.

| Pair | Split in pair | Stage raw → adjusted | Corr raw → adj | Sharpe raw → adj |
|---|---|---|---|---|
| AAPL-GOOGL | AAPL 4:1, GOOGL 20:1 | rejected (corr) → correlated | 0.29 → 0.71 | −0.28 → −0.01 |
| AAPL-META | AAPL 4:1 | rejected (corr) → correlated | 0.42 → 0.61 | **+0.49 → +0.08** |
| GOOGL-META | GOOGL 20:1 | rejected (corr) → correlated | 0.37 → 0.68 | −0.53 → −0.39 |
| GOOGL-MSFT | GOOGL 20:1 | rejected (corr) → correlated | 0.47 → 0.81 | −0.46 → −0.44 |
| INTC-NVDA | NVDA 4:1 | rejected (corr) → correlated | 0.50 → 0.62 | −0.30 → −0.27 |

Sign flips without a stage change: **AMD-AVGO +0.30 → −0.15** (AVGO 10:1 split 2024-07-15, inside the
trading window — the fake −90 % day pushes the z-score to +7 and opens a "winning" trade, see
`pair_zscore_raw_vs_adj.png`), AVGO-TXN +0.15 → −0.29.

Splits only hurt correlation in the screening step here; cointegration rejected nearly everything in both
variants (1/37), so with this window and threshold the coint stage is the bottleneck, not the data.

### Delisted security after the delist date

| Pair | Sharpe before cut | Total return before cut | Sharpe after cut | Total return after cut |
|---|---|---|---|---|
| BAC-FRCB | +1.71 | −10,379,400 % | −2.48 | −36 % |
| FRCB-JPM | +1.56 | −4,349,869 % | −2.54 | −41 % |
| FRCB-WFC | +1.66 | −395,077,636 % | −2.35 | −63 % |

After First Republic was delisted (2023-05-01) yfinance keeps serving it as OTC ticker `FRCB` at
$0.0005–$0.04. Sub-penny ticks produce ±100–600 % daily returns (201 days with |return| > 40 %).
The Sharpe ratio looks great while the pair loses everything — a metric that silently lies.

## Surprises (by area)

### Sources
1. **yfinance `Close` is already split-adjusted** even with `auto_adjust=False` (only `Adj Close` adds
   dividends). NVDA 2024-06-07 shows $120.89; the real close was $1,208.88. True unadjusted prices must be
   rebuilt from the `Stock Splits` column: `close_unadj(t) = close(t) × Π ratio(s), s > t`.
   Consequence: yfinance history **changes retroactively after every new split** — a raw file downloaded
   today and one downloaded after the next split disagree on every older day.
2. **Volume is split-adjusted too** (scaled ×ratio), so the same rule applies to volume.
3. **Stooq CSV download is blocked**: `stooq.com/q/d/l/?s=nvda.us&i=d` now returns an HTML page with a
   JavaScript proof-of-work challenge instead of CSV. A second source needs a different provider
   (candidates for #18: Tiingo free tier — has unadjusted + adjusted + `splitFactor` and delisted tickers;
   Alpha Vantage free tier — 25 calls/day). Source-disagreement scenario (#73) is blocked until #18 decides.
4. SEC `company_tickers_exchange.json` works with any `User-Agent` containing an email; 10,435 rows
   (Nasdaq 4,376, NYSE 3,290, OTC 2,542, no exchange 176, CBOE 44, TXSE 7). It contains warrants,
   units, preferreds — needs a common-stock filter.

### Delisted tickers / survivorship
5. **yfinance has nothing for most delisted tickers**: SIVB, FRC, TWTR, ATVI, XLNX, CELG and ~45 more
   former S&P 500 members returned 0 rows. Coverage found only where the company kept trading OTC under a
   new symbol: FRCB (full history from 2015), SBNY (only from 2024-08).
   → The point-in-time universe (#53) cannot rely on yfinance alone.
6. When OTC history exists it continues after the delist date and must be **cut at the delist date**
   (see table above). Raw keeps it; staging must end the security at `delist_date`.

### Ticker changes / reuse
7. **FB → META**: yfinance returns Meta's full history under `META` (2015+ in our probe), so no stitching is
   needed for prices from yfinance — but SEC/older sources and any data keyed on `FB` will not match.
8. **Ticker reuse**: `FB` today is *ProShares S&P 500 Dynamic Daily Buffer ETF* (from 2025-06-26).
   A naive join on ticker would glue an ETF onto Meta's history. Tickers are **not** stable keys —
   the warehouse needs a security id + validity dates (SCD2, #34).

### Data quality
9. No missing days, no null closes and no zero-volume days for the 19 live large caps (2019–2026).
   Gap scenarios (#74) will need **injected** faults; real gaps will not show up in large caps.
10. 7 splits in the window; every |unadjusted return| > 40 % on a live ticker was explained by a split
    on the same day (7/7). All 201 unexplained jumps came from the delisted OTC series → a
    `price_jump` check matched against the split table separates them cleanly.
11. `trade_date` comes back as `datetime64[s]` (pandas 2 / yfinance 1.x) but `datetime64[ms]` after a
    Parquet round-trip — contracts should say **DATE**, not timestamp.

### Workflow / speed
12. Everything is fast at this size: 20 tickers × 8 years download in ~2 s, pair funnel for 3 variants
    × 37 pairs in < 1 s. Scale, not speed, is the reason for Spark.
13. The funnel needs the **reject reason** at each stage (we used: `corr 0.29 < 0.5`,
    `coint p 0.44 ≥ 0.05`) — without it the 5 flips above are invisible.

## Size estimate for #19

50 random NYSE/Nasdaq common stocks from the SEC list, 10 years (2016-10 → 2026-09):

| | Value |
|---|---|
| Tickers with data | 50 / 50 |
| Avg rows per ticker | 1,912 (median 2,512, max 2,519) |
| Common-stock tickers on SEC list (NYSE + Nasdaq, symbol heuristic) | 5,842 |
| **Full universe estimate (survivors only)** | **≈ 11.2 M rows**, ≈ 260 MB Parquet |
| S&P 500 incl. ~350 historical members, 15 y | ≈ 2.7 M rows |

Both options clear the ≥ 1 M row requirement. Posted on #19.

## What goes into the contracts

| Finding | Contract |
|---|---|
| yfinance close is split-adjusted; store `close` as delivered + `stock_splits`, never claim it is unadjusted | raw (#20) |
| Raw files carry `ingested_at`; re-downloads may differ after new splits → keep every ingestion, don't overwrite | raw (#20) |
| `close_unadj = close × split_factor` rebuilt in staging, `split_factor` column kept | staging (#21) |
| Securities have `delist_date`; staging drops rows after it into quarantine (`reason = after_delist`) | raw + staging |
| `trade_date` is DATE | all |
| Ticker ≠ security; `security_id` + `valid_from/valid_to` | warehouse (#23) |
| Funnel stores stage reached + reject reason + metric value | curated (#22) |
| Second price source undecided (Stooq blocked) | #18 / raw `source` enum left open |
