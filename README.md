# 694DM-Project: PairLake

Local, zero-cost data platform for daily stock data that shows **how data problems change
trading conclusions — and catches them automatically**. Pairs trading is the test workload:
the same pairs are screened and backtested on several versions of the data (raw vs. cleaned,
survivors-only vs. incl. delisted, yfinance vs. Stooq), and every data-quality issue is
linked to the conclusions it affected.

Stack (all in Docker): PostgreSQL · MinIO (S3-compatible lake) · Airflow ·
PySpark · DuckDB · Streamlit

Project map, scenarios and owners: [Architecture Map.md](Architecture%20Map.md)

## Quick start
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
