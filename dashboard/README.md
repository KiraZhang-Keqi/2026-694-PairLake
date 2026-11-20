# Dashboard (#9)

Web app at http://localhost:8501: a FastAPI JSON API ([server.py](server.py)) over the DuckDB summary tables, and a
static front end in [web/](web/) (vanilla JS + Vega-Lite, no build step). It answers what a notebook cannot: which data
issues the pipeline found, how it handled them, and how each one changed the pair trading decisions.

| Page | Issue | Reads |
|---|---|---|
| Overview: key takeaways, risk register, pipeline status | #9 | `summary_*`, `meta.*` |
| Impact analysis: one data risk, before vs. after its control | #70 | `summary_variant_compare`, `summary_issue_impact`, `summary_scenarios` |
| Data quality: pipeline map, issue log, run history | #48 | `meta.*`, live from PostgreSQL (falls back to the snapshot in DuckDB) |
| Pair explorer: one pair across every data version | #47 | `summary_variant_compare`, `summary_pair_audit`, `summary_pair_zscore` |

The API returns ids and numbers only; all wording lives in [web/app.js](web/app.js). API docs: http://localhost:8501/api/docs.

## Data

```text
curated parquet ──#44 load_curated.py──▶ fact_pair_* ─┐
meta.dq_check_results ──#69 dq/impact.py──▶ meta.dq_issue_impact
                                                     ├─#46 refresh_summaries.py──▶ summary_* (DuckDB) ──▶ dashboard
meta.* (PostgreSQL) ── snapshot ─────────────────────┘
```

* **Warehouse:** `/opt/warehouse/pairlake.duckdb`, filled by the DAG. Used once `summary_variant_compare` has rows.
* **Demo:** `/opt/warehouse/demo.duckdb` from `make demo-data`: synthetic prices and pair results for 18 tickers that run
  through the same loader, impact and summary code ([warehouse/mock_data.py](../warehouse/mock_data.py)). The status bar
  shows "Demo" and every page footer says the pair results are synthetic.
* With both present, the source button in the top bar switches between them. `DASHBOARD_DATA=warehouse|demo` sets the default.

Scenario presets come from [config/scenarios.yml](../config/scenarios.yml). To add a scenario, edit that file, not the code.

## Run

```bash
make demo-data     # mock pair results (until #39-#43 deliver)
make dashboard     # rebuild + restart the dashboard service
# with real data:
make curated VARIANT=yf_clean_survivors && make impact && make summaries
```

The `dashboard/` folder is bind-mounted, so code edits show up after a browser refresh. Rebuild only when
the Dockerfile changes. Fonts load from Google Fonts and fall back to system fonts offline.
