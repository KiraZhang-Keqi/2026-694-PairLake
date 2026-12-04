# Scenario: ticker change (FB → META) (#75)

**Question.** When a company changes its ticker symbol, does a naive loader treat the old and the new symbol as two
different stocks, and does that change which pairs the research accepts?

**Short answer.** Yes. Without the mapping, Meta becomes two stocks with half a year of history each: all 111 of its
pairs are rejected for short history (142 of the 250 days the formation window needs), 111 phantom `FB` pairs appear,
and the research even pairs Meta with itself (`FB:META`). With the mapping, every Meta pair is judged on its full 2022
history. PairLake logs the problem in both cases (`ticker_change`, warn without the mapping, fix with it) and links it
to all 111 Meta pairs. At the current correlation gate (0.8) no Meta pair is traded in either version, so the book's
P&L does not move; the damage is in *why* the pairs are rejected (a data artifact instead of a market reason), which a
lower gate would turn into different trades (see [Impact](#impact-dev-universe-2022-formation-window)).

## Narrative

Facebook became Meta on 2022-06-09 and its symbol changed from FB to META. A loader that keys prices by symbol sees two
short histories: FB ends on 2022-06-08 and META starts on 2022-06-09. Every pair with META then has too little history
in a formation window that crosses the rename, so it is rejected for short history even though the company traded
the whole time. The danger grows later: the symbol FB is now used by an unrelated ETF (from 2025-06-26), so a loader
that still asks for "FB" silently gets a different security. PairLake keeps one `security_id` per company
(SCD Type 2 `dim_security`, #34), maps the old symbol only before its change date, and logs every rename it handled.

## What the real data does

yfinance today serves Meta's **whole** history under `META`; there are no `FB` rows, and `FB` returns the ETF
(docs/sources.md). So with freshly downloaded yfinance data the mapping has nothing to do, and the `ticker_change` check
passes. The two-histories problem appears in data downloaded **before** the rename, or from a source that keeps the old
symbol. Raw is append-only, so such a download would stay in the lake. To demonstrate it on today's data, the
scenario labels Meta's pre-rename rows `FB` with the fault injector, exactly as a pre-2022 download had them:

```bash
python -m dq.inject old_symbol --ticker META --date 2022-06-09 --input <raw prices file or dir> --output <copy>
```

## Detection: the `ticker_change` check

`spark_jobs/adjust_prices.py`, step 1 (ticker mapping), runs for every variant and window:

| Variant | ticker_mapping | Severity | Action | What happens to the data |
|---|---|---|---|---|
| `yf_splitadj_survivors` (before) | off | major | **warn** | FB and META stay two separate, shorter histories |
| `yf_clean_survivors` (after) | on | major | **fix** | FB rows before 2022-06-09 are relabelled META; `source_ticker` keeps `FB` |

One row in `meta.dq_check_results` per rename with old-symbol rows in the window: `check_name = 'ticker_change'`,
`ticker` = the new symbol (so `dq/impact.py` links it to that stock's pairs), `date_from` / `date_to` = first and last
old-symbol row, `rows_failed` = number of those rows, and `detail` = old and new symbol, change date, whether it was
mapped. A window with no old-symbol rows logs one passed row.

```sql
SELECT result_id, variant_id, action, ticker, date_from, date_to, rows_failed, detail
FROM meta.dq_check_results
WHERE check_name = 'ticker_change' AND NOT passed
ORDER BY variant_id, date_from;
```

**Tested** (`python -m spark_jobs.staging_selftest`, synthetic rename OLDX → NEWX on 2024-06-10 inside the test window):

- mapping on (`yf_clean_pit`): one issue, action `fix`, ticker NEWX, 5 rows from 2024-06-03 to 2024-06-07; the output
  has one NEWX series over all 10 trading days, the first 5 with `source_ticker = OLDX`, and no jump at the rename
- mapping off (`yf_raw_survivors`): the same issue with action `warn`; the output keeps OLDX (5 days) and NEWX (5 days)
  apart
- daily runs give the same output as one run over the whole window

## Impact (dev universe, 2022 formation window)

**Setup** (run 2026-11-30 on the team snapshot `data-2026-11-29`): the 191 dev tickers, formation 2022-01-01 →
2022-12-31, test 2023-01-01 → 2024-12-31, correlation gate 0.8, cointegration p < 0.05, same code and parameters in
both variants. Meta's pre-rename rows were labelled `FB` in the one raw file that holds Meta's 2022 prices
(`raw/prices/source=yfinance/dt=2026-10-20/part-20220101_20241231-001.parquet`, 109 rows, 2022-01-03 → 2022-06-08).

| | Before (`yf_splitadj_survivors`, mapping off) | After (`yf_clean_survivors`, mapping on) |
|---|---:|---:|
| Meta pairs screened | 111 (110 sector peers + `FB:META`) | 110 |
| … rejected for short history | **111** (142 paired days, needs 250) | 1 (peer listed late in 2022) |
| … rejected for correlation < 0.8 | 0 (never reached the gate) | 109 |
| … passed correlation / traded | 0 / 0 | 0 / 0 |
| Phantom `FB` pairs (Meta's first half-year as its own stock) | 111, all rejected for short history | 0 |
| Pairs traded in the whole book · avg Sharpe | 17 · −0.04 | 17 · −0.04 |

Example, `GOOGL:META`: before, "only 141 paired returns of history (needs 250)"; after, correlation 0.68 below 0.80.
Same verdict (rejected at the first gate), different reason: before, the data decides; after, the market does. With any
correlation gate below 0.68 the same pair would pass correlation only with the mapping on; at the agreed 0.8 (and at 0.7)
it is rejected either way.

**Detection evidence** (`meta.dq_check_results`):

| result_id | variant | severity | action | ticker | rows | window | effect |
|---|---|---|---|---|---:|---|---|
| 857 | `yf_splitadj_survivors` | major | warn | META | 109 | 2022-01-03 → 2022-06-08 | FB and META kept apart: META history starts 2022-06-09 |
| 962 | `yf_clean_survivors` | major | fix | META | 109 | 2022-01-03 → 2022-06-08 | FB rows relabelled META: one continuous history |

**Impact evidence** (`meta.dq_issue_impact`, `make impact`): the issue is linked to all **111** Meta pairs, stage
`screening`. One is flagged `verdict_changed`: `FB:META`, which exists only without the mapping (Meta paired with
itself). The 111 phantom `FB` pairs show up on the dashboard as decision changes with "no logged issue", because the
issue is logged under the new symbol `META`.

![Dashboard: Impact analysis → Ticker change](dashboard_ticker_change.png)

Dashboard: Impact analysis → Ticker change (preset `ticker` in `config/scenarios.yml`).

### Reproduce

```bash
X="docker compose -f infra/docker-compose.yml exec -T airflow-scheduler"
# 1. relabel Meta's pre-rename rows (keep a copy of the original file first)
$X python -m dq.inject old_symbol --ticker META --date 2022-06-09 --input <raw file> --output <injected copy>
#    ...and put the injected copy in place of the raw file
# 2. staging + warehouse for both variants
for v in yf_splitadj_survivors yf_clean_survivors; do
  $X spark-submit spark_jobs/clean_prices.py  --variant $v --start 2022-01-01 --end 2024-12-31
  $X spark-submit spark_jobs/adjust_prices.py --variant $v --start 2022-01-01 --end 2024-12-31
  $X python warehouse/load_prices.py          --variant $v --start 2022-01-01 --end 2024-12-31
done
# 3. pairs (dev sector file; FB takes META's sector from config/ticker_changes.csv, so the run without mapping
#    screens FB as its own security). The permissive policy excludes prices outside the dev sector file.
for v in yf_splitadj_survivors yf_clean_survivors; do
  $X spark-submit spark_jobs/pair_variants.py --variant $v \
     --formation-start 2022-01-01 --formation-end 2022-12-31 --test-start 2023-01-01 --test-end 2024-12-31 \
     --sector-csv config/universe_dev.csv --unmapped-ticker-policy permissive \
     --prices-root s3a://lake/processed/prices --curated-root s3a://lake/curated
done
# 4. warehouse + impact + dashboard
make curated VARIANT=yf_splitadj_survivors && make curated VARIANT=yf_clean_survivors && make impact && make summaries
```

### Limits

* One formation window and the dev universe only; the full 1,200-ticker run is still open (#39, #42).
* At a 0.8 correlation gate the scenario changes the *reason* for rejecting Meta's pairs, not the traded book. The gate
  is 0.8 (#39, the curated contract and the job default); whether to lower it is an open team decision.
* The injection edits one raw file in the local lake; restore it from the copy (or from the snapshot) afterwards.
