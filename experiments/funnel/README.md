# Pair Screening Funnel — Issues #39–#41

This evidence summarizes the restored six-variant DuckDB warehouse.

- `stage_counts.csv`: counts by variant and last funnel stage.
- `funnel.svg`: stacked visualization of the same counts.

Every candidate pair receives one funnel record. The stage shown is the last stage reached, not necessarily a passed stage. A row marked `correlated` may have failed cointegration.

The counts were exported from `fact_pair_funnel` joined to `dim_variant`. They are not measurements of screening runtime.
