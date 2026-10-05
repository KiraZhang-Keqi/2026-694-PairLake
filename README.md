# 694DM-Project: PairLake

Local, zero-cost data platform that turns free daily stock data into
pairs-trading signals and backtests.

Stack (all in Docker): PostgreSQL · MinIO (S3-compatible lake) · Airflow ·
PySpark · DuckDB · Streamlit

## Quick start
```bash
cp .env.example .env
make up        # first run builds the Airflow image (~10 min)
make check     # should print 4 x OK
```
Full instructions: [docs/setup.md](docs/setup.md)

## Repo layout
| Folder | Contents |
|---|---|
| `ingestion/` | Download prices, tickers, splits/dividends into the raw layer |
| `dags/` | Airflow DAGs |
| `spark_jobs/` | PySpark transforms (`common/spark.py` builds the SparkSession) |
| `dq/` | Data-quality checks |
| `warehouse/` | DuckDB / PostgreSQL DDL |
| `dashboard/` | Streamlit app |
| `experiments/` | Benchmark and design experiments |
| `docs/contracts/` | Schema contract at every layer handoff |
| `scripts/` | Health check and smoke tests |
| `docker/` | Dockerfiles and DB init scripts |

Workflow rules: [CONTRIBUTING.md](CONTRIBUTING.md)
