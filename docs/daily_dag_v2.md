# PairLake Daily DAG v2

The `pairlake_daily` DAG retains the v1 ingestion and staging chain, then adds
weekly pair screening and daily signals/backtesting:

```text
register_variants
  -> [extract_securities, extract_corporate_actions]
  -> extract
  -> validate_schema
  -> quality_checks_raw
  -> build_trading_calendar
  -> spark_clean_adjust
  -> quality_checks_staging
  -> init_warehouse
  -> load_duckdb
  -> update_metadata
  -> weekly_screening_branch
       -> [select_weekly_window -> spark_pair_screening -> record_weekly_formation
          | skip_weekly_screening]
  -> resolve_formation_window
  -> daily_analysis_branch
       -> [spark_signals_backtest -> finalize_pair_funnel -> load_curated
          | skip_daily_signals_backtest -> skip_curated_load]
  -> dq_impact
  -> quality_checks_curated
```

`load_curated` precedes `dq_impact` because impact computation reads curated
pair-funnel and backtest facts from DuckDB. Curated quality checks run after the
load and verify fact-to-dimension references and fact keys.

## Formation and test windows

- The weekly screen branch runs on Monday logical dates that are NYSE trading
  sessions.
- Screening uses the 252 NYSE trading sessions through the calendar day before
  `ds`. This keeps the daily test date strictly later than the formation end.
- A formation window is accepted only if every selected trading date has
  processed prices for the selected variant. Missing expected dates fail
  explicitly; the selector does not shorten or shift the window.
- The window is recorded in an Airflow Variable only after both candidate
  screening and cointegration succeed. The variable retains formation history:
  a backfill selects the latest successful formation before its logical date,
  even after a more recent run. With no eligible marker, daily analytics skips.
- Signals and backtesting recompute from the first trading session after the
  selected formation through `ds`. This preserves rolling and position history
  within that formation. The daily task also supplies the formation-period
  prices as rolling warm-up; these prices produce no test-period positions or
  signals. Market holidays are skipped; a missing processed partition anywhere
  in the test window blocks the run.
- Each daily curated load selects only the exact formation and test windows;
  it does not re-read overlapping output windows. Signal dates outside the test
  window and backtest bounds that do not match it block the load. If analytics
  is skipped, the curated load is skipped too.

**Incomplete:** the selected strategy carries open positions on their original
formation and hedge ratio until exit, then uses the new formation. The signal
state machine accepts an initial position, but persistence and orchestration of
the original formation per open position are not wired up. Until they are,
the DAG blocks a formation change when the preceding trading day has open
positions, rather than silently resetting them. It also blocks the transition
if the preceding day's curated load is not recorded as successful. The DAG
does not yet implement the complete selected carry-forward policy.

The synthetic `assign_positions_across_formations` helper selects the original
model's score while a position is open and requires the original formation and
hedge ratio when resuming an open position. `summarize_path` can calculate
lagged P&L from previous-close prices and a per-day hedge ratio. These helpers
are not yet wired to the daily Spark job, curated persistence, or impact
analysis; they do not remove the formation-transition guard.

The curated loader also supports `--persist-daily-state` for scoped grid
signals that include `model_formation_start`, `model_formation_end`, and
`model_hedge_ratio`. It stores open positions and snapshot markers in the
same DuckDB transaction as the curated facts, and rejects changes that
would invalidate later daily snapshots. The daily Spark entry point reads
`warehouse.common.latest_daily_position_state` strictly before the
recomputation window and passes its positions and original model fields to
signal generation. A missing snapshot blocks the run; an explicitly empty
snapshot is distinct and can proceed. Nonempty state blocks publication until
carry-aware backtesting is implemented, and held pairs or models absent from
the current formation are rejected rather than silently discarded. The daily
Spark job does not yet produce the model columns required to save snapshots,
so existing installations need a safe bootstrap and persistence integration
before this workflow can run normally.

The screening implementation reuses `spark_jobs/pair_candidates.py` followed
by `spark_jobs/pair_cointegration.py`. The daily task reuses
`spark_jobs/pair_backtest.py`, which computes the configured parameter-grid
signals and backtest results. `spark_jobs/finalize_pair_funnel.py` publishes
the final `pair_funnel` output by calling the existing
`pair_variant_compare.finalize_funnel` logic; it does not duplicate its
verdict rules.

Weekly screening and manual variant runs screen pairs on the 191 dev tickers
(`config/universe_dev.csv`, team decision 2026-12-04): about 7,500 same-sector
pairs per variant instead of about 78,000 on the 1,200 milestone tickers, which
peaked at 3.9 GiB of the scheduler's 4 GiB. Prices cover more tickers, so both
DAGs pass `--unmapped-ticker-policy permissive`: priced tickers that are not in
the sector file are left out with a warning. `init_warehouse` keeps
`universe_milestone.csv`, because `dim_security` must cover every priced ticker.
The standalone screening and variant commands still default to
`config/universe_milestone.csv` and `strict` (fails if a priced ticker has no
valid mapping, reporting up to 20 unmapped tickers).

## DuckDB price load window

`load_duckdb` loads the inclusive interval from `macros.ds_add(ds, -7)` through
`ds`. This preserves the seven-calendar-day lookback so previously
forward-filled trading-day rows are available in DuckDB.

`init_warehouse` uses the logical `ds` as the dimension effective date and
selects the most recent raw security and ticker-change snapshot per source at
or before that date. Historical runs fail if a source has no eligible
snapshot, either dataset has no snapshots, or a universe ticker lacks a CIK,
name, or sector-mappable SIC in its eligible security snapshot. They do not
silently substitute current config-seed attributes for missing historical data.
Current-date initialization retains the static seed fallback when no snapshot
files exist. Out-of-order dimension
changes preserve later versions and rekey existing price and pair facts when
a version is split, in the same warehouse transaction. SCD1 corrections are
preserved when a later version is already present. The snapshots are
ingestion-time observations, not proof of historically complete security
attributes; the warehouse cannot infer a prior value that was never captured.

## Curated quality checks

`warehouse/quality_curated.py` checks the loaded variant's curated fact tables
for resolved security, sector, and date keys, plus duplicate fact-grain keys.
Critical failures are logged and return exit code 2, so Airflow reports the
task as blocked.

## Manual variant runs

The separate `pairlake_variants` DAG has no automatic schedule. It registers
variants, initializes warehouse dimensions from the milestone universe, and
runs one analytics, curated-load, and curated-quality chain per entry in
`config/variants.yml`. The DAG runs at most one task at a time; impact runs
only after all variant chains succeed.

A manual run must provide `formation_start`, `formation_end`, `test_start`,
and `test_end`. Each load requires Parquet for the requested formation and
test windows, including empty outputs, and replaces only those windows.
Missing output blocks the load rather than falling back to an older window.
The key checks can pass on legitimately empty tables, so verify Parquet and
warehouse counts separately before claiming #44 or end-to-end completion.

Unlike the daily DAG, manual variant runs historically calculate rolling
statistics from test-window prices only. Set the manual DAG parameter
`"warmup_from_formation": true`, or pass `--warmup-from-formation` to
`pair_variants.py`, to use formation-period prices for rolling warm-up.
The default remains test-window-only to preserve existing results. The mode
can change signals, backtests, and funnel verdicts; both modes write to the
same variant/window paths, so rerunning a window replaces its prior outputs.

Variant analytics materializes reusable stages with Spark `DISK_ONLY` storage
and releases intermediate stages and returned outputs on success or failure.
This reduces recomputation and executor-memory pressure but consumes local
Spark disk and does not truncate the Spark logical plan. It is not a guarantee
that a full variant fits available RAM or disk, and unlike an executor-local
checkpoint, cached partitions can be recomputed after loss.

For example, from the repository root:

```bash
docker compose -f infra/docker-compose.yml exec airflow-scheduler \
  airflow dags trigger pairlake_variants \
  --conf '{"formation_start":"2022-01-03","formation_end":"2022-12-30","test_start":"2023-01-03","test_end":"2023-12-29"}'
```

## Local resource and storage safety

The local Compose stack uses Airflow `LocalExecutor`; Spark runs inside the
Airflow scheduler container. Defaults are `local[2]`, a 2 GiB Spark driver, and
a 4 GiB scheduler memory limit. Compose limits Airflow parallelism to one task
globally, and `pairlake_variants` also caps itself at one active task. This
serializes the six variant jobs and limits each Spark job to two local workers
without changing or deleting any data. Keep these settings unless host and
Docker Desktop memory have been measured with headroom for higher concurrency.

A storage error is not fixed by increasing Airflow memory. Before changing
Docker Desktop disk allocation, identify the filesystem named in the error and
compare host, Docker, container-temp, and named-volume capacity. These checks
are read-only:

```powershell
Get-Volume -DriveLetter C | Select-Object Size,SizeRemaining
docker system df
docker exec pairlake-airflow-scheduler-1 df -h /tmp /opt/warehouse
docker exec pairlake-minio-1 df -h /data
```

`docker system df` reports Docker usage, not the configured maximum size of the
Docker Desktop disk image. Check that limit in Docker Desktop's Resources
settings. Do not prune or remove volumes to diagnose a full-disk error.

## Remaining end-to-end validation

Run the following only inside an isolated Airflow environment configured to
use a writable working copy of the verified snapshot and its own PostgreSQL
metadata database. Do not point it at another person's stack or the preserved
snapshot volumes. Set Airflow parallelism to 1 and Spark to `local[1]` before
starting Airflow. Monitor host and container memory and disk during every
run; stop if other workloads are at risk. The memory needed for the full
milestone universe has not yet been measured.

The isolated environment needs its own initialized Airflow database and
`warehouse/meta_ddl.sql` applied to its separate PairLake PostgreSQL database.
Set `POSTGRES_DB`, `POSTGRES_USER`, and `POSTGRES_PASSWORD` to that metadata
database, `AIRFLOW__DATABASE__SQL_ALCHEMY_CONN` to the separate Airflow
database, `MINIO_ENDPOINT` and the MinIO credentials to the isolated store,
and `WAREHOUSE_DIR` to the isolated warehouse. Mount the repository code,
provide a writable `/opt/airflow/data`, and make
`/opt/airflow/experiments/variants` writable for comparison outputs. Preserve
the clean working volumes and test evidence between commands.

From the isolated Airflow container, capture logs and record the counts after
each daily run (choose a new output file, not the historical evidence CSV):

```bash
airflow dags test pairlake_daily 2024-06-10
python experiments/idempotency/count_rows.py --date 2024-06-10 \
  --label rerun-1 --output /opt/airflow/data/issue35-counts.csv
airflow dags test pairlake_daily 2024-06-10
python experiments/idempotency/count_rows.py --date 2024-06-10 \
  --label rerun-2 --output /opt/airflow/data/issue35-counts.csv
airflow dags backfill -s 2024-05-01 -e 2024-05-31 pairlake_daily
python experiments/idempotency/count_rows.py --start 2024-05-01 --end 2024-05-31 \
  --label backfill --output /opt/airflow/data/issue35-counts.csv
```

Compare the two daily count records, including duplicate columns. Check every
May date, including the zero-data May 27 holiday, and verify zero duplicates.
For failure, downstream-skipping, interrupted-Spark recovery, and silent-data
scenarios, use disposable fault inputs as described in
[failure_handling.md](failure_handling.md); record DAG task states and
metadata, not just individual command exits.

After confirming that the staged dates are present for all six variants, run
the manual DAG with a formation window covering the 2024-06-10 NVDA split:

```bash
airflow dags test pairlake_variants 2024-06-11 \
  --conf '{"formation_start":"2023-01-03","formation_end":"2024-06-10","test_start":"2024-06-11","test_end":"2024-06-28"}'
```

Verify each task's final state, metadata run and check records, and each
variant's four curated Parquet counts against the corresponding DuckDB fact
counts for those windows. Confirm that `meta.dq_issue_impact` contains every
affected NVDA pair and its verdict change for a recorded split issue. An
empty output may be valid for a particular input, but it does not satisfy
#44's requirement that all four tables be populated for every variant. These
commands are a procedure, not evidence that the full runs have passed.

A focused synthetic integration test in `tests/test_curated_windows.py` loads
one row into each of the four fact tables for each of two variants, repeats
the loads, runs the curated key checks, and detects an NVDA pair verdict
change. It does not replace the real-data #44 verification.

## Focused tests

Run the DAG structure, window selection, and post-load quality-check tests
from the repository root:

```bash
python -m unittest discover -s tests -p "test_pairlake_daily_dag.py"
python -m unittest discover -s tests -p "test_pairlake_variants_dag.py"
python -m unittest discover -s tests -p "test_pairlake_windows.py"
python -m unittest discover -s tests -p "test_quality_curated.py"
```
