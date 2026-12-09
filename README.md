# PairLake

PairLake is a local data platform for investigating how financial data quality
can change pairs-trading conclusions. It compares results across price sources,
cleaning rules, and universe definitions, while recording data-quality checks
and their potential impact on pairs. It is a research project, not investment
advice.

## Architecture and workflow

```text
yfinance / Tiingo prices + securities / corporate actions
                        |
                        v
                 MinIO raw lake
                        |
              validation + PySpark
                        v
          processed prices by data variant
                        |
              screening + cointegration
              signals + backtesting
                        v
         curated data -> DuckDB facts and summaries -> dashboard
                        ^
 PostgreSQL metadata ---+  runs, checks, variants and issue impacts

 Airflow orchestrates ingestion, transformations and analysis.
```

Ingestion collects prices from yfinance or Tiingo, SEC and manual security
records, ticker changes, and corporate actions. Spark cleans and adjusts prices
in the MinIO lake; variants define the source, cleaning profile, and
survivors-only or point-in-time treatment. Pair jobs screen candidates, test
cointegration, generate signals, and backtest them.

Checks can block, quarantine, fix, or warn, depending on the check and variant.
PostgreSQL stores pipeline and data-quality metadata; DuckDB stores price and
pair facts and dashboard summaries. Issue-impact records associate quality
issues with affected pairs and differences between variants, not necessarily
proof of causation.

The `pairlake_daily` DAG runs a selected variant, with weekly screening and
daily analysis when the required history and formation window are available.
The manual `pairlake_variants` DAG runs analytics for registered variants on
specified windows. The daily position carry-forward policy is not fully wired
up, and full real-data end-to-end validation remains outstanding; see
[Daily DAG v2](docs/daily_dag_v2.md) for limitations and prerequisites.

## Start the full stack

Prerequisites: Docker Desktop with Docker Compose and at least 8 GB of memory
allocated to Docker, Git, and `make`. On Windows, use WSL2 with Docker Desktop
integration. Run the following from the repository root:

```bash
test -f infra/.env || cp infra/.env.example infra/.env
```

Configure `infra/.env` for your environment before starting. SEC access uses a
user agent with a contact email, or locally downloaded SEC files; Tiingo
requires an API key. See [data sources](docs/sources.md) for source limitations
and access.
The example credentials are for local development; do not commit `.env`.

```bash
make up
```

Once the services are ready, initialize metadata and run the health checks:

```bash
make meta
make check
```

`make up` builds and starts the Compose services; `make meta` initializes or
upgrades the PostgreSQL metadata schema and registers datasets. See
[setup instructions](docs/setup.md) for configuration and troubleshooting.
The setup document's Streamlit reference is outdated: the current dashboard
uses FastAPI and a static web frontend.

Open the **dashboard** at [localhost:8501](http://localhost:8501/) and the
**Airflow UI** at [localhost:8080](http://localhost:8080/). For
dashboard-specific instructions, see [dashboard/README.md](dashboard/README.md).
Starting the stack does not itself guarantee populated analytics: real-data
runs need the appropriate source access, staged history, and formation/test
windows. After analytics results have been generated and loaded and impacts
computed, `make summaries` refreshes the dashboard summary tables; it does not
run the underlying real-data pair-analysis pipeline. See
[Daily DAG v2](docs/daily_dag_v2.md).

## Synthetic demo

For an isolated demonstration, run:

```bash
make demo
```

Open the [synthetic hero comparison](http://localhost:8502/#/stories/hero).
This generates synthetic prices and mock pair results, then uses the warehouse
loader and summary code. It does **not** download market data or run the
Airflow/Spark pipeline. The demo uses a separate Compose project and DuckDB
volume; rerunning it replaces its dedicated demo database.

The configured [synthetic fault](demo/faults.yml) injects a price spike into
the uncleaned yfinance variants; clean variants use the known pristine
synthetic price.
This controlled comparison does not demonstrate that the real DQ pipeline
detected or repaired the spike. Demo results are not investment evidence.

## Repository structure

| Path | Purpose |
|---|---|
| [`config/`](config/) | Universes, sector mappings, data variants, and scenario presets |
| [`ingestion/`](ingestion/) | Price, securities, corporate-action, and backfill ingestion |
| [`dags/`](dags/) | Airflow daily, variant, and other workflow DAGs |
| [`spark_jobs/`](spark_jobs/) | Price transformations, pair screening, signals, and backtests |
| [`dq/`](dq/) | Data-quality checks, metadata logging, impact analysis, and fault injection |
| [`warehouse/`](warehouse/) | DuckDB schemas, loaders and summaries; PostgreSQL metadata schema |
| [`dashboard/`](dashboard/) | FastAPI API and static JavaScript/Vega-Lite frontend |
| [`demo/`](demo/) | Isolated synthetic demo generator and fault configuration |
| [`infra/`](infra/) | Docker Compose, images, environment template, and health checks |
| [`docs/`](docs/) | Setup, contracts, pipeline design, and operational guides |
| [`experiments/`](experiments/) | Benchmarks and data-quality scenarios |
| [`prototype/`](prototype/) | Initial notebook and findings |
| [`tests/`](tests/) | Pipeline, warehouse, and data-quality tests |

## More information

- [Data variants](docs/variants.md) and [raw/staging handoff](docs/handoffs/raw_staging.md)
- [Data contracts](docs/contracts/README.md) and [data-quality framework](dq/README.md)
- [Lineage and decision flow](docs/lineage.md): where every dataset comes from and what each check does when it fails
- [Platform-value scenarios](experiments/scenarios/README.md): split, source disagreement, missing days, ticker change, survivorship, headline
- [Failure handling](docs/failure_handling.md)
- [Contributing](CONTRIBUTING.md) and [project architecture map](Architecture%20Map.md)
