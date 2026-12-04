# Dataset sizes: development vs. full universe (#19)

Two universes, same code. Develop and test everything on **dev**; run the final numbers on **full**.

| | Dev universe | Full universe |
|---|---|---|
| Purpose | fast iteration, every scenario reproducible in minutes | course size requirement (≥ 1 M price rows), final results |
| Tickers | **191** (`config/universe_dev.csv`) | **≈ 5,800** NYSE + Nasdaq common stocks on the SEC list, + delisted where a source has them |
| Sectors | Technology (120), Utilities (55), + scenario sectors: Financials (13), Autos (3) | all SIC-mapped sectors |
| Window | **2022-01-01 → 2024-12-31** (753 trading days) | **2016-10-01 → 2026-09-30** (10 years) |
| Price rows (`fact_daily_price`, one source, one variant) | **136,613** measured | **≈ 11.2 M** estimated |
| Raw Parquet (snappy) | 3.6 MB measured | ≈ 300 MB estimated |
| yfinance download time | < 1 min | tens of minutes (batched, rate-limited; measure in #37) |

Row counts are counted **once**: one source, one data variant, table `fact_daily_price`.
Copies per source or per variant do not add to the requirement.

## Dev universe

Built by `python config/build_universe_dev.py` (add `--measure` to re-run the numbers above).

**Why 2022–2024 and not "the last 3 years":** this window contains almost every scenario event:

| Event | Date | Scenario |
|---|---|---|
| AMZN 20:1, GOOGL 20:1, TSLA 3:1 splits | 2022-06 → 2022-08 | split (#72) |
| FB → META ticker change | 2022-06-09 | ticker change (#75) |
| SIVB, SBNY, FRC failures / delisting | 2023-03 → 2023-05 | survivorship (#53) |
| NVDA 10:1, AVGO 10:1 splits | 2024-06-10, 2024-07-15 | split (#72), headline (#76) |

AAPL's 4:1 split (2020-08-31) falls outside the window. AAPL stays in as a large-cap anchor, and the
prototype (#66) covers its split on 2019–2026 data.

**Selection rule:**
1. SEC `company_tickers_exchange.json`, NYSE + Nasdaq only, warrants/units/rights/preferreds dropped by
   symbol shape, one share class per CIK.
2. Sector from the SIC code in `data.sec.gov/submissions/CIK##########.json`:
   Technology = SIC 3570–3579, 3600–3699, 7370–7379; Utilities = 4900–4991.
3. The SEC list is (roughly) ordered by market cap, so we take the top 120 Technology and top 55 Utilities names.
4. Forced in: every scenario ticker (`role = scenario`) and its same-sector peers (`role = scenario_peer`).
5. Dropped: 9 of today's large caps that were not listed yet in 2022–2024 (0 rows in the window).

**Coverage check (`--measure`, yfinance, run 2026-10-09):**

| | Count | Notes |
|---|---|---|
| Tickers with data | 190 / 191 | |
| No data | 1 | SIVB — delisted, not on yfinance; needs the second source (#18) |
| Partial history (IPO inside window) | 13 | ARM, RDDT, GEV, … — real late listings, not gaps |
| Post-delisting OTC only | 1 | SBNY: only 2024-08 → 2024-12 (OTC), the pre-failure history is missing |
| Full history incl. post-delisting OTC | 1 | FRCB (First Republic) — staging must cut it at the delist date |
| Internal missing days | **0** | no ticker has a gap inside its own history |

→ "Tickers with known gaps" do not exist in yfinance for this universe. The missing-days scenario (#74)
must use **injected** gaps (`dq/inject.py`), and we keep SBNY / FRCB as the real-world gap/delisting cases.

**Look-ahead bias:** building a 2022 universe from today's SEC list includes companies that only
exist today and leaves out companies that died (SIVB). That is exactly the survivors-only vs.
point-in-time difference the survivorship scenario (#53) shows.

## Milestone and full universe: how to build and load (#27, #37, #63)

| | Milestone | Full |
|---|---|---|
| File | `config/universe_milestone.csv` (1,200 tickers) | `config/universe_full.csv` (≈ 5,000–6,000 tickers) |
| Content | dev universe + largest companies on the SEC list | dev universe + all NYSE + Nasdaq common stocks + former S&P 500 members |
| Window | 2020-01-01 → 2024-12-31 downloaded; **2022-01-01 → 2024-12-31 in the warehouse** (see below) | 2016-10-01 → 2026-09-30 |
| Expected rows | > 1 M (estimate until measured) | ≈ 11 M (estimate until measured) |

Run inside the Airflow image (prefix: `docker compose -f infra/docker-compose.yml exec -T airflow-scheduler`):

```bash
python -m ingestion.universe                                    # needs SEC_USER_AGENT; ~15-20 min, resumable
python -m ingestion.backfill --tickers-file config/universe_milestone.csv \
       --start 2020-01-01 --end 2024-12-31 --dt <today>         # same command + same --dt resumes
python -m ingestion.corporate_actions --tickers-file config/universe_milestone.csv   # staging needs the splits
python -m ingestion.securities --tickers-file config/universe_milestone.csv          # SIC for the same tickers
# then per variant and year: clean_prices.py, adjust_prices.py (--start/--end), warehouse load
```

The backfill prints a Markdown section (rows per year, size, runtime, failed tickers); paste it below.

**Notes**
* A ticker that starts or stops inside the window is not a failure. Failed = no rows at all, a missing year between
  two years with rows, or a download error that survived the retry.
* No fallback to a second source: Stooq is blocked and the Tiingo free tier cannot carry 1,000+ tickers
  ([sources.md](sources.md)). A rate limit stops the backfill; resume it later.
* Former S&P 500 members carry `index_exit`, which is not a delist date. `suspect_reused` in the report lists those
  whose first row is after the exit: probably another company owns the symbol now. Check them before using `pit`.
* `dq.raw_checks --stage quality` loads a whole `dt` into pandas; not sized for 11 M rows in a 4 GB container.
* The dev universe rule `[WUR]$` dropped common stocks whose symbol ends in W, U or R (NOW, MU, PLTR, UBER, SNOW).
  `ingestion/universe.py` only drops 5-letter Nasdaq symbols; `universe_dev.csv` itself is unchanged.

**Measured (2026-11-25):** 1,161 of 1,200 tickers have yfinance prices (38 return no rows for 2020–2024, plus SIVB,
which only Tiingo has); 1,396,925 raw rows 2020–2024. Tiingo: 190 of the 191 dev tickers, 2022–2024, 137,789 rows,
plus December 2021 for the 177 tickers listed by then (3,884 rows, added 2026-12-04) so that 2022-01-03 has a return.

### Warehouse scope: 2022–2024 (decided 2026-11-29)

The course asks for ≥ 1 M rows in the primary table and recommends keeping the whole database under about 256 MB
(a free host). With 2020–2024 in all six variants, `fact_daily_price` had 5,855,340 rows and the DuckDB file was 504 MB
(461 MB compacted). Measured alternatives (`fact_daily_price` alone, copied without its primary key):

| Option | Rows | Size |
|---|---:|---:|
| 6 variants, 2020–2024, 1,200 tickers (before) | 5,855,340 | 461 MB |
| **6 variants, 2022–2024, 1,200 tickers (chosen)** | **3,684,711** | **182 MB** |
| 6 variants, 2020–2024, 500 tickers | 2,763,361 | 158 MB |
| 4 yfinance variants, 2022–2024 | 3,412,652 | 173 MB |
| chosen option without `run_id`, `source_ticker` | 3,684,711 | 189 MB |

Why 2022–2024: every variant covers the same years (Tiingo only has 2022–2024), the scenario events are inside
(SVB, Signature, First Republic in 2023; the 2022 and 2024 splits), and it leaves about 70 MB for the pair results.
Dropping columns does not help: DuckDB already compresses the repeated strings.

**Measured after the reload:** 3,684,899 rows (the extra 188 are one daily DAG test day, 2026-11-24, in
`yf_raw_survivors`). With the primary key `(variant_key, security_key, date_key)` the file was 290 MiB: the key's index
alone took about 110 MiB. The key was dropped (2026-11-29, see the warehouse contract); the loader keeps the grain
unique. **DuckDB file now: 177 MiB (186 MB)**, under the 256 MB target with room for the pair results.

The ≥ 1 M rows are counted on the whole table, as the course asks (3.68 M); one yfinance variant alone has about
853k (warehouse contract changelog, 2026-11-29).

The lake is not cut: MinIO keeps 2020–2024 (raw and staging), so the warehouse can be reloaded with a longer window:

```bash
python warehouse/init_db.py --tickers-file config/universe_milestone.csv
python warehouse/load_prices.py --variant <variant> --start 2022-01-01 --end 2026-12-31     # once per variant
```

### Sharing the data

MinIO and DuckDB live on each laptop. Rebuilding them needs the hand-downloaded SEC file (1.5 GB), the yfinance
backfill and about 5 hours of Tiingo downloads. Instead, one person exports a snapshot and the others restore it:

```bash
make snapshot-export                                            # -> data/snapshots/pairlake.tar
gh release download data-2026-12-04 -p pairlake.tar -D data/snapshots    # or from the repo's Releases page
make snapshot-restore FILE=data/snapshots/pairlake.tar          # add ARGS=--force to replace existing data
```

The current snapshot is attached to the GitHub release `data-2026-12-04` (private repo; release files are not in git,
so the "never commit data" rule holds). A new export goes into a new release. `data-2026-12-04` replaces `data-2026-11-29`:
the older one has no Tiingo return on 2022-01-03 (see [sources.md](sources.md#second-price-source-tiingo)), which flips pairs
near the 0.8 correlation gate in the source-disagreement scenario.

The snapshot holds all of `raw/` and `quarantine/raw/`, `processed/` and `quarantine/staging/` from 2022-01-01, and a
compacted copy of the DuckDB file ([warehouse/snapshot.py](../warehouse/snapshot.py)); on 2026-12-04 that was 11,668 objects and a 680 MiB
file, exported in under a minute. Share it outside git (data never goes in git). Restoring needs the containers
running (`make up`).

## Full universe

**Estimate method** (prototype #66, section 7): 50 random tickers from the 5,842 NYSE + Nasdaq
common stocks, 10 years of yfinance prices.

| | Value |
|---|---|
| Tickers with data | 50 / 50 |
| Avg rows per ticker | 1,912 (median 2,512, max possible 2,519) |
| Estimate | 1,912 × 5,842 ≈ **11.2 M rows** |
| Bytes per row (Parquet, snappy) | 23–27 |
| Estimate size | ≈ 260–300 MB |

**Options, from cheapest to fullest:**

| Option | Rows (est.) | ≥ 1 M? | Survivorship scenario? |
|---|---|---|---|
| S&P 500 current members × 10 y | ≈ 1.2 M | yes, barely | no |
| S&P 500 incl. historical / delisted members × 15 y | ≈ 1.5–2.7 M | yes | **yes** |
| All SEC common stocks × 10 y (survivors) | ≈ 11.2 M | yes | no |
| All SEC common stocks × 10 y + delisted | ≈ 12 M+ | yes | yes, if a source has delisted prices |

**Recommendation:** run the full pipeline on **all SEC common stocks × 10 years** (≈ 11 M rows — enough
headroom for the Spark/partitioning benchmarks) and add **historical S&P 500 members incl. delisted** for
the point-in-time variant. If the full backfill (#37) is too slow on a laptop, fall back to
S&P 500 incl. historical members × 15 y (still ≥ 1.5 M rows).

**Open dependency:** delisted prices. yfinance returned 0 rows for ~50 tested delisted tickers
(prototype FINDINGS #5). The point-in-time variant needs the second source chosen in #18.
