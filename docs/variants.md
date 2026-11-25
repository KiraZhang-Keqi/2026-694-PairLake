# Data variants (#67)

A **data variant** is one version of the cleaned price data: **source × cleaning profile × universe mode**
([staging contract](contracts/staging.md#data-variants)). Every job takes `--variant <variant_id>` and writes
`variant_id` + `run_id` on each row, so the pair results of two variants can be compared with the same query.

* Registry: [`config/variants.yml`](../config/variants.yml) → `meta.data_variants` (PostgreSQL) → `dim_variant` (DuckDB, #32).
* Loader: `python -m dq.variants` (run at DAG start; idempotent). `python -m dq.variants --check` exits 1 when the
  YAML and meta differ.
* `config_hash` = first 16 hex chars of SHA-256 over the resolved entry (profile fields + variant fields, sorted
  JSON). A changed hash means the variant now produces different data, so re-run its staging jobs.

## Current variants

| `variant_id` | Source | Profile | Universe | `split_adjust` | `gap_policy` | `ticker_mapping` | `dq_exclusions` |
|---|---|---|---|---|---|---|---|
| `yf_raw_survivors` | yfinance | raw | survivors | off | none | off | off |
| `yf_splitadj_survivors` | yfinance | splitadj | survivors | **on** | none | off | off |
| `yf_clean_survivors` | yfinance | clean | survivors | on | ffill_1 | **on** | **on** |
| `yf_clean_pit` | yfinance | clean | **pit** | on | ffill_1 | on | on |
| `tiingo_clean_survivors` | tiingo | clean | survivors | on | ffill_1 | on | on |
| `tiingo_clean_pit` | tiingo | clean | **pit** | on | ffill_1 | on | on |

What the flags do is defined in the staging contract: `split_adjust` (`adj_close = close / split_factor`),
`gap_policy` (`none` / `ffill_<n>`), `ticker_mapping` (FB rows → META before 2022-06-09), `dq_exclusions` (soft checks
quarantine instead of warn), `universe_mode` (`survivors` drops delisted securities, `pit` keeps them and cuts at
`delist_date`).

## Adding a variant

1. Add an entry under `variants:` in `config/variants.yml`. Name it `<source>_<profile>_<universe>`; scenario
   variants on injected data add a tag, e.g. `yf_inject_checksoff_survivors` (#74).
2. Use an existing profile or add one under `profiles:`. A variant may override single profile fields, e.g.
   ```yaml
   yf_ffill5_survivors:
     source: yfinance
     cleaning_profile: clean
     universe_mode: survivors
     gap_policy: ffill_5          # override
     description: "clean, but fill gaps up to 5 days (#55)"
   ```
3. `make meta && docker compose -f infra/docker-compose.yml exec -T airflow-scheduler python -m dq.variants`
4. Run the staging jobs with `--variant <new id>` (see [handoffs/raw_staging.md](handoffs/raw_staging.md)).
5. Describe it in the scenario README that uses it. Never rename or delete a variant that has results; add a new one.
