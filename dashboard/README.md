# Dashboard (#9)

Streamlit app at http://localhost:8501. It shows what a notebook cannot: which data issues the pipeline found, what it did
about them, and how each one changed the pair verdicts. Price and z-score charts are supporting views only.

| Page | Issue | Reads |
|---|---|---|
| Start here | #9 | summary tables |
| Pipeline & issues | #48 | `meta.*`, live from PostgreSQL (falls back to the snapshot in DuckDB) |
| Pair lookup | #47 | `summary_variant_compare`, `summary_pair_audit`, `summary_pair_zscore` |
| Scenario stories | #70 | `summary_variant_compare`, `summary_issue_impact`, `summary_scenarios` |

## Data

```text
curated parquet ──#44 load_curated.py──▶ fact_pair_* ─┐
meta.dq_check_results ──#69 dq/impact.py──▶ meta.dq_issue_impact
                                                     ├─#46 refresh_summaries.py──▶ summary_* (DuckDB) ──▶ dashboard
meta.* (PostgreSQL) ── snapshot ─────────────────────┘
```

* **Warehouse:** `/opt/warehouse/pairlake.duckdb`, filled by the DAG. Used once `summary_variant_compare` has rows.
* **Demo:** `/opt/warehouse/demo.duckdb` from `make demo-data`: synthetic prices and pair results that run through
  the same loader, impact and summary code ([warehouse/mock_data.py](../warehouse/mock_data.py)). Every page then
  shows a "mock data" banner.
* With both present, the sidebar lets you switch. `DASHBOARD_DATA=warehouse|demo` sets the default.

Scenario presets come from [config/scenarios.yml](../config/scenarios.yml). To add a scenario, edit that file, not the code.

## Run

```bash
make demo-data     # mock pair results (until #39-#43 deliver)
make dashboard     # rebuild + restart the streamlit service
# with real data:
make curated VARIANT=yf_clean_survivors && make impact && make summaries
```

The `dashboard/` folder is bind-mounted, so code edits show up after a browser refresh. Rebuild only when
the Dockerfile changes.
