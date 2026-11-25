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
       -> [spark_signals_backtest -> finalize_pair_funnel
          | skip_daily_signals_backtest]
  -> load_curated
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
- The window is stored in an Airflow Variable only after both candidate
  screening and cointegration succeed. Daily runs use that latest successful
  window; no marker means daily signals/backtesting are skipped until screening
  succeeds.
- Signals and backtesting use `ds` as both the test start and end. Market
  holidays are skipped. A missing processed price partition for a trading `ds`
  fails instead of substituting another date.

The screening implementation reuses `spark_jobs/pair_candidates.py` followed
by `spark_jobs/pair_cointegration.py`. The daily task reuses
`spark_jobs/pair_backtest.py`, which computes the configured parameter-grid
signals and backtest results. `spark_jobs/finalize_pair_funnel.py` publishes
the final `pair_funnel` output by calling the existing
`pair_variant_compare.finalize_funnel` logic; it does not duplicate its
verdict rules.

## DuckDB price load window

`load_duckdb` loads the inclusive interval from `macros.ds_add(ds, -7)` through
`ds`. This preserves the seven-calendar-day lookback so previously
forward-filled trading-day rows are available in DuckDB.

## Curated quality checks

`warehouse/quality_curated.py` checks the loaded variant's curated fact tables
for resolved security, sector, and date keys, plus duplicate fact-grain keys.
Critical failures are logged and return exit code 2, so Airflow reports the
task as blocked.

## Manual variant runs

The separate `pairlake_variants` DAG has no automatic schedule. It creates one
independent task per entry in `config/variants.yml` and invokes the existing
`spark_jobs/pair_variants.py` runner once for that variant. A manual run must
provide `formation_start`, `formation_end`, `test_start`, and `test_end`; the
runner validates that the test window starts after formation and that the
variant's staged price partitions exist.

For example, from the repository root:

```bash
docker compose -f infra/docker-compose.yml exec airflow-scheduler \
  airflow dags trigger pairlake_variants \
  --conf '{"formation_start":"2022-01-03","formation_end":"2022-12-30","test_start":"2023-01-03","test_end":"2023-12-29"}'
```

## Focused tests

Run the DAG structure, window selection, and post-load quality-check tests
from the repository root:

```bash
python -m unittest discover -s tests -p "test_pairlake_daily_dag.py"
python -m unittest discover -s tests -p "test_pairlake_variants_dag.py"
python -m unittest discover -s tests -p "test_pairlake_windows.py"
python -m unittest discover -s tests -p "test_quality_curated.py"
```
