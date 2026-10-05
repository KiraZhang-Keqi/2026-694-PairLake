# 694DM-Project: PairLake

Local, zero-cost data platform that turns free daily stock data into
pairs-trading signals and backtests.

Stack (all in Docker): PostgreSQL · MinIO (S3-compatible lake) · Airflow ·
PySpark · DuckDB · Streamlit

## Quick start
```bash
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
| `infra/` | docker-compose, Dockerfiles, `.env.example`, health check scripts |

Workflow rules: [CONTRIBUTING.md](CONTRIBUTING.md)
