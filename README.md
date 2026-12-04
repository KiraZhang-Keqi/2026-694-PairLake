# 694DM-Project: PairLake

Local, zero-cost data platform for daily stock data that shows **how data problems change
trading conclusions — and catches them automatically**. Pairs trading is the test workload:
the same pairs are screened and backtested on several versions of the data (raw vs. cleaned,
survivors-only vs. incl. delisted, yfinance vs. Stooq), and every data-quality issue is
linked to the conclusions it affected.

Stack (all in Docker): PostgreSQL · MinIO (S3-compatible lake) · Airflow ·
PySpark · DuckDB · FastAPI dashboard

Project map, scenarios and owners: [Architecture Map.md](Architecture%20Map.md)

## Architecture

```text
Sources -> MinIO raw -> Spark staging -> pair screening / signals / backtests
                            |                    |
                            v                    v
                     DQ + metadata       DuckDB facts + summaries -> dashboard
                            \--------------------^
                  Airflow orchestrates the full pipeline
```

The demo below is a separate synthetic-data path: Python generates prices and
calculated pair results, then uses the warehouse loader and summary code.
It does **not** execute the Airflow/Spark DAG or download market data.

## Synthetic demo

Install Docker Desktop (with Docker Compose) and `make`. On Windows, run from
WSL2 with Docker Desktop integration enabled. From the repository root:

```bash
make demo
```

The first run builds container images; later runs regenerate the data. Open
[the hero comparison](http://localhost:8502/#/stories/hero). All prices,
faults and results are **synthetic**, not investment evidence. The demo uses
the existing mock-data screening parameters, not the production Spark pipeline.

The runner injects the configured AVGO price spike from
[`demo/faults.yml`](demo/faults.yml) into the synthetic yfinance prices used
by the uncleaned variants. Clean variants use the known pristine synthetic
price; this is a controlled comparison, not a claim that the real DQ pipeline
detected or repaired the spike. Other simulated split, gap, ticker and
delisting effects come from the existing mock-data generator. The hero preset
compares `yf_raw_survivors` with `yf_clean_pit`; other presets are defined in
[`config/scenarios.yml`](config/scenarios.yml). The issue-impact links show
exposure and observed differences, not proof that the injected spike alone
caused every difference between variants.

The synthetic generator uses seed 695 and covers 18 tickers from 2019 through
2024. Its presets
illustrate splits, ticker changes, missing days, survivorship and source
disagreement; `hero` combines the naive and cleaned point-in-time variants.
Only the configured injected spike is recorded as a demo issue; the other
simulated effects are not independently detected by this runner. The injected
spike has its own check name, separate from split checks, and is logged only
for variants that contain it. Impact links are limited to verdict flips that
disappear in the same variant without the injection; price and return changes
that do not cause a new verdict flip are still visible in the comparison.

The generated dataset is retained in the demo database as
`demo_synthetic_prices`: one row per canonical ticker and date, with
`source_ticker` (including historical FB and FRC aliases), pristine
`pristine_adj_close`, and `injected_adj_close`. These are synthetic inputs
before the mock variant transformations, not downloaded prices. The table is
regenerated with the same seed and faults on each run. To inspect it after
`make demo`:

```bash
PAIRLAKE_ENV_FILE=.env.example docker compose --env-file infra/.env.example -f infra/docker-compose.yml -p pairlake-issue60-demo exec demo-dashboard python -c "import duckdb; c=duckdb.connect('/opt/warehouse/issue60-demo.duckdb', read_only=True); print(c.execute('SELECT * FROM demo_synthetic_prices LIMIT 5').df())"
```

The dashboard explicitly reads `issue60-demo.duckdb` from a dedicated Docker
volume in the `pairlake-issue60-demo` Compose project. It never uses the
shared `pairlake.duckdb` warehouse or shared MinIO/Postgres data. Re-running
replaces only the dedicated demo database. To stop the demo while retaining
its data:

```bash
PAIRLAKE_ENV_FILE=.env.example docker compose --env-file infra/.env.example -f infra/docker-compose.yml -p pairlake-issue60-demo --profile demo down
```

If port 8502 is occupied, free it before starting the demo. The full stack and
demo can otherwise run independently.

## Full stack setup

```bash
make up        # first run builds the Airflow image (~10 min)
make check     # should print 4 x OK
```
Full instructions: [docs/setup.md](docs/setup.md)

## Repo layout
| Folder | Contents |
|---|---|
| `prototype/` | Notebook prototype and findings (#66) |
| `config/` | Ticker universes, SIC → sector map, data variants (`variants.yml`) |
| `demo/` | Synthetic demo fault configuration and isolated database runner |
| `ingestion/` | Download prices (two sources), tickers incl. delisted, splits/dividends into the raw layer |
| `dags/` | Airflow DAGs (daily pipeline, variant fan-out) |
| `spark_jobs/` | PySpark transforms (`common/spark.py` builds the SparkSession) |
| `dq/` | Data-quality checks, actions, impact logging, fault injection (`inject.py`) |
| `warehouse/` | DuckDB / PostgreSQL DDL and loaders |
| `dashboard/` | Streamlit app: issue inspector, pair audit trail, before/after comparison |
| `experiments/scenarios/` | Platform-value scenarios (one folder each) |
| `experiments/` | Benchmarks and design experiments |
| `docs/contracts/` | Schema contract at every layer handoff |
| `infra/` | docker-compose, Dockerfiles, `.env.example`, health check scripts |

Workflow rules: [CONTRIBUTING.md](CONTRIBUTING.md)

Raw + staging layers for the DAG, warehouse and pairs owners: [docs/handoffs/raw_staging.md](docs/handoffs/raw_staging.md)
(data sources: [docs/sources.md](docs/sources.md), variants: [docs/variants.md](docs/variants.md))

## Failure-handling demo

The fault injector writes copies; use a disposable Parquet input and a different,
unused output path. For example, with `/tmp/raw.parquet` inside the Airflow
scheduler container:

```bash
docker compose -f infra/docker-compose.yml exec -T airflow-scheduler \
  python -m dq.inject price_x100 \
  --input /tmp/raw.parquet --output /tmp/price-x100.parquet \
  --ticker NVDA --date 2024-06-10
```

See [docs/failure_handling.md](docs/failure_handling.md) for all scenarios,
detection actions, and the limits of the existing validation evidence.

Issue board is generated from `pairlake_issues.py` — see the docstring at the top of that file.
