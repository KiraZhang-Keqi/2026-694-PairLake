# Scenario: ticker change (FB → META) (#75)

**Question.** When a company changes its ticker symbol, does a naive loader treat the old and the new symbol as two
different stocks, and does that change which pairs the research accepts?

**Short answer so far.** Yes, and PairLake now catches it: every run logs a `ticker_change` issue for each rename with
old-symbol rows in its window. With ticker mapping on, the pipeline fixes it (one continuous history under the new
symbol); with mapping off, it warns that the two histories stay apart. The pair-level before/after comparison is
pending: it needs the pair jobs (#39–#43, PRs #97, #103, #104).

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

## Impact: pending the pair jobs

To fill in once #39–#43 are merged and the two variants have pair results:

| | Before (`yf_splitadj_survivors`, mapping off) | After (`yf_clean_survivors`, mapping on) |
|---|---|---|
| META pairs screened | TODO | TODO |
| META pairs rejected for short history | TODO | TODO |
| META pairs traded | TODO | TODO |
| Average Sharpe of META pairs traded | TODO | TODO |
| Pairs that flip (accepted ↔ rejected) | TODO | |

Evidence to attach: the `ticker_change` rows above for both variants, and the rows in `meta.dq_issue_impact` that link
those issues to META's pairs (`make impact`), e.g. `GOOGL:META`. The dashboard shows the comparison under
Impact analysis → Ticker change (preset `ticker` in `config/scenarios.yml`).
