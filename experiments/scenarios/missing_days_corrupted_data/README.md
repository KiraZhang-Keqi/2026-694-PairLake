# Missing days and corrupted data

**Status: screening, comparison and impact persistence executed; meaningful
backtesting remains blocked by insufficient history.** The lake has 30
price dates: 22 in May 2024, 2024-06-10, and seven in November–December
2026. The existing screen requires 250 aligned observations, and the
available test window is shorter than the shortest 30-day rolling signal.
No financial metrics have been invented.

## Integrated scenario runner

The manual `pairlake_issue74` DAG calls [run.py](./run.py), which creates a
UUID-scoped lake prefix, a separate PostgreSQL database with `meta` tables,
and a separate local DuckDB warehouse. It copies existing raw inputs and
reference snapshots, injects faults into the copied raw files, and runs the
existing `clean_prices`, `adjust_prices`, calendar check, `pair_variants`,
warehouse loaders, and `dq.impact` logic. The unchecked staging jobs use
the explicit `--disable-dq` experimental flag; the other two use checks
and `ffill_1`. All variants use the same formation window, test window,
screening defaults, and backtest parameter grid; the production minimum of
250 observations is not changed.

A corrupt Parquet file cannot be consumed by Spark even when DQ is disabled.
The runner first attempts unchecked staging on that input and expects a
file-specific failure. It then runs the actual raw schema validator, records
the block and quarantine copy, and removes only the isolated corrupt input.
All three analytical variants run **after that recovery**, so their pair
comparison measures the missing days and spike, not continued consumption
of an unreadable file. The raw schema failure has no ticker and cannot be
linked to a pair by `dq.impact`.

The runner writes full-grid comparison and flip Parquet under
`s3://lake/tmp/<run-id>/analytics/`, alongside `pair_comparison.csv`,
`pair_counts.csv`, and `comparison.svg`. The CSV uses the default
`lb60_in2.0_out0.5` parameter set; `traded` is counted as accepted and other
present verdicts as rejected. Impact records compare the checked variant
against both unchecked and clean, using actual checked-variant DQ issue IDs.
The scenario database and local warehouse paths are printed at startup.

An uninterrupted run of the final DAG callable on the available May 2024
data completed using database `issue74_1f23218943dc` and
`s3://lake/tmp/issue74_1f23218943dc/`. Spark failed on
`issue74-corrupt.parquet` even without DQ; schema validation blocked it
and copied it to quarantine. After recovery, the actual staging jobs
produced 4,092 baseline rows and 4,090 each for unchecked and checked.
Checked staging quarantined two price-jump rows and filled two one-day gaps.
The `meta.dq_check_results` entries are schema block 1, price-jump
quarantines 805–806, filled gaps 812 and 814, and unfilled two-day gap 813.
The callable was executed directly, not scheduled as an Airflow task; no
Airflow task state was captured.

Run in an environment using **this worktree's code**, with existing Docker
services, data, and PostgreSQL `CREATEDB` permission:

```powershell
python -m experiments.scenarios.missing_days_corrupted_data.run `
  --formation-start 2024-05-01 --formation-end 2024-05-22 `
  --test-start 2024-05-23 --test-end 2024-05-31 `
  --ticker AAPL --drop-date 2024-05-08 --drop-date 2024-05-22 `
  --spike-date 2024-05-14
```

These example windows use available data and cannot produce valid
250-observation screening or a meaningful backtest. Supply windows and
fault dates covered by sufficient existing raw data for the full experiment.
The Airflow DAG accepts the same values as parameters. Each invocation
creates new persistent isolated resources and does not clean them up.

## Earlier isolated probes

On 2026-12-03, the earlier probe read the existing May 2024 yfinance raw files and selected the
22 AAPL rows. `dq.inject.apply_scenario` removed 2024-05-08 and 2024-05-22
and multiplied AAPL OHLC and adjusted close on 2024-05-14 by 100. The
20-row result was saved once and used for the subsequent probes. No shared
raw, staging, or warehouse data was overwritten.

For the price probe, returns were calculated directly from the selected raw
adjusted closes; `PriceJump(0.4)` and `apply_checks` were then run with
quarantine. For the gap probe, `find_gaps` was run on the injected input and
on the quarantined output; `fill_gaps(..., 1)` was then run on the latter
and `log_gaps` recorded the outcome. These are isolated calls to the same
functions used by the staging jobs, **not** executions of `adjust_prices`
or `quality_checks_staging`. The diagnostic gap check on the unchecked
input was run after injection for evidence; it does not mean an unchecked
pipeline run occurred.

Separately, `dq.inject.corrupt_parquet` created an unreadable file in a new
raw source. The actual `dq.raw_checks --stage schema` CLI consumed it, logged
the failure, copied the file to quarantine, and exited 2. This was the same
CLI used by the DAG's `validate_schema` task, invoked manually; no Airflow
task state was captured. In the DAG, that task precedes downstream quality
and processing tasks, but a downstream stop was not independently observed.

## Observed DQ responses

| Input / fault | Check and action | Actual evidence |
|---|---|---|
| Clean AAPL | `price_jump` passed | Result 1604, 22 rows retained |
| 100× spike | `price_jump` quarantine | Results 1605 and 1606: May 14 spike and May 15 return from the spike; 20 input rows, 2 quarantined, 18 retained |
| Two removed days | `missing_days` warn before fill | Results 1607–1608, May 8 and May 22; 1609 reports 2/22 missing days, above 5% |
| After quarantine | `missing_days` warn | Results 1611–1613: the two original gaps plus a two-day May 14–15 gap |
| One-day fill | `missing_days` fix | Results 1616 and 1618: the two original one-day gaps filled; 1617: the two-day quarantine gap remains unfilled and warns |
| Corrupt file | `schema_matches` block; copy to quarantine | Result 1603; run `issue74.validate_schema.2024-05-14.1` status `blocked`, CLI exit 2 |

`missing_days_pct` continues to count filled days as missing, by design: row
1619 records 4/22 (18.18%). A price spike can therefore quarantine both the
spike and the following normal-price row, leaving a gap too long for
`ffill_1`. The clean price check and the independent gap/fill probes
completed; they are not evidence that the full downstream pipeline ran.

## Integrated pair comparison and impact

The integrated run screened the same pair universe and parameters
for all variants. All pairs were rejected with `insufficient_history`.
The columns below refer to the default parameter set; metrics and trade
counts are unavailable because no backtests ran, not zero.

| Variant | Pairs found | Accepted / rejected | Sharpe | Total return | Trades | Verdict flips |
|---|---:|---:|---:|---:|---:|---|
| Clean, checks enabled | 8,436 | 0 / 8,436 | unavailable | unavailable | unavailable | baseline |
| Injected, checks disabled | 8,436 | 0 / 8,436 | unavailable | unavailable | unavailable | 0 vs clean |
| Injected, checks enabled | 8,436 | 0 / 8,436 | unavailable | unavailable | unavailable | 0 vs clean; 0 vs unchecked |

These are real screening results but do not establish the investment impact
of the injected faults. The pair-level verdicts and metrics are in
`analytics/pair_comparison.csv`; the complete parameter-grid comparison
and flips are stored in the same isolated lake prefix.

In database `issue74_1f23218943dc`, `meta.dq_issue_impact` contains **1,170
persisted rows**: five checked-variant AAPL issue IDs (805, 806, 812, 813,
814), 117 affected pairs each, compared against both the clean and unchecked
variants. No impact row reports a changed verdict. For example, issue 805
overlaps `AAPL:ADBE` by one trading day and records `same_sector` before
and after. The impact module compares funnel stages and Sharpe signs; this
is distinct from the final-verdict flip comparison above. The corrupt-file
result is table-level and has no ticker or date range, so the existing
impact computation cannot link it to a pair. The earlier standalone probe
has no impact records.

![Observed integrated staging and screening results](./row_counts.svg)

To inspect the integrated evidence, connect to the isolated database and run:

```sql
SELECT result_id, run_id, check_name, action, ticker, date_from, date_to, detail
FROM meta.dq_check_results
WHERE result_id IN (1, 805, 806, 812, 813, 814)
ORDER BY result_id;

SELECT issue_id, count(*) AS impact_rows,
       count(*) FILTER (WHERE verdict_changed) AS changed
FROM meta.dq_issue_impact
GROUP BY issue_id ORDER BY issue_id;
```

## Evidence and reproduction

The probe input and output are persisted under
`s3://lake/tmp/issue74_3c7e434efcf6/`, including `clean.parquet`,
`injected.parquet`, the price-check outputs, the quarantine file, and
`filled/`. The isolated corrupt input is
`s3://lake/raw/prices/source=issue74_corrupt_20261203/dt=2024-05-14/part-corrupt.parquet`;
its quarantine copy is under the corresponding
`s3://lake/quarantine/raw/prices/source=issue74_corrupt_20261203/dt=2024-05-14/schema_matches/`.
Probe variant IDs start with `issue74_3c7e434efcf6_`; they are metadata
identifiers, not entries in the pipeline variant configuration.

The PostgreSQL evidence can be retrieved without relying on the row numbers
being portable to another environment:

```sql
SELECT result_id, run_id, variant_id, check_name, action, passed,
       rows_failed, ticker, date_from, date_to, detail, quarantine_path
FROM meta.dq_check_results
WHERE run_id = 'issue74.validate_schema.2024-05-14.1'
   OR variant_id LIKE 'issue74_3c7e434efcf6_%'
ORDER BY result_id;
```

The following PowerShell command runs the isolated price and gap probes
again with new UUID-scoped paths and a **new PostgreSQL database** containing
its own `meta` schema. The database and lake objects persist for inspection;
each run creates another database, so its PostgreSQL user needs `CREATEDB`.
The command does not create probe variants in the shared metadata database.
It requires the running Airflow container to use the same code revision and lake. The existing
container in this experiment mounted a different worktree; the original
price and gap functions were verified to match, and the fill function was
executed from a copy of this worktree's `adjust_prices.py`.

```powershell
Get-Content -Raw experiments\scenarios\missing_days_corrupted_data\probe.py |
  docker exec -i -e 'SPARK_MASTER=local[2]' pairlake-airflow-scheduler-1 python -
```

The isolation change was exercised on 2026-12-03 using database
`issue74_75203bcbf874` and `s3://lake/tmp/issue74_75203bcbf874/`.
Its price and fill runs recorded the same 22, 20, 18 and 20 row counts
described above. The shared registry had zero variants with that
run's prefix. The earlier evidence numbered 1603–1620 remains in the
shared metadata database; the earlier `issue74_3c7e434efcf6_*` variant
entries also remain there and may be imported by warehouse initialization.

The corrupt-file CLI was run separately with
`python -m dq.raw_checks --stage schema --source issue74_corrupt_20261203 --dt 2024-05-14 --run-id issue74.validate_schema.2024-05-14.1`.
Do not rerun it with that same run ID: it refers to the recorded evidence.

**Next step:** run the final runner uninterrupted with existing continuous
market data sufficient for the unchanged formation and test requirements;
then inspect the resulting backtests, metrics, and verdict flips.
