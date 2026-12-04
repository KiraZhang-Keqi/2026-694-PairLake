# Environment setup

Goal: every teammate runs the same stack with one command.

## 1. Prerequisites
- **Docker Desktop** (Mac, Windows, or Linux)
- In Docker Desktop → Settings → Resources, give Docker **at least 8 GB RAM**
- **git** and **GitHub CLI** (`gh`)
- **make**
  - Mac: run `xcode-select --install` if `make` is missing
  - Windows: use WSL2 (Ubuntu) and run everything inside it

## 2. Get the code
```bash
gh repo clone KiraZhang-Keqi/2026-694-PairLake
cd 2026-694-PairLake
cp infra/.env.example infra/.env
```

## 3. Start everything
```bash
make up
```
The first run builds the Airflow + Spark image and takes ~10 minutes.
Later runs take seconds.

## 4. Check it works
| What | How | Expected |
|---|---|---|
| MinIO console | http://localhost:9001 (login from `infra/.env`) | bucket `lake` exists |
| PostgreSQL | `docker compose -f infra/docker-compose.yml exec postgres psql -U pairlake pairlake` | `pairlake=#` prompt (`\q` to quit) |
| Airflow UI | http://localhost:8080 (admin / admin) | UI loads, DAG `healthcheck` listed |
| Spark ↔ MinIO | `make smoke` | `SPARK S3A SMOKE TEST: OK` |
| Streamlit + DuckDB | http://localhost:8501 (after `make smoke`) | `SELECT 42` → 42, `read_parquet` row count from MinIO |
| Everything | `make check` | 4 × OK |

## 5. Daily commands
| Command | What it does |
|---|---|
| `make up` | start (and rebuild if the Dockerfile changed) |
| `make down` | stop, keep data |
| `make reset` | stop **and delete all data** (Postgres + MinIO) |
| `make logs` | follow logs |
| `make ps` | list services and their state |
| `make check` | run the health check |
| `make meta` | create/upgrade the `meta` schema in Postgres and register the contract datasets (idempotent; run after `make up` and after pulling a DDL change) |

## 6. Troubleshooting
- **Port already in use (5432 / 8080 / 8501 / 9000 / 9001)**: another program uses it.
  Stop it, or for Postgres set `POSTGRES_PORT=5433` in `infra/.env`; for the others change the
  left-hand port in `infra/docker-compose.yml`.
- **`minio/minio` pull denied**: those images were removed from Docker Hub.
  We use `pgsty/minio` (set in `infra/.env`). Make sure your `infra/.env` is up to date with `infra/.env.example`.
- **Bucket `lake` missing / Airflow DB missing after changing `infra/.env`**: init only runs on
  empty volumes. Run `make reset` then `make up`.
- **Scheduler killed / Spark out of memory** (task exit code -9): the Airflow containers run Spark with
  `SPARK_MASTER=local[2]` (2 cores per job); lower it to `local[1]` or lower `SPARK_DRIVER_MEMORY` in
  `infra/.env`, or raise Docker Desktop RAM and `AIRFLOW_MEM_LIMIT`. Then `make up`.
- **Apple Silicon (M1/M2/M3)**: all images are multi-arch; nothing extra needed.
- **Windows line endings**: `.gitattributes` forces LF. If you cloned before it existed,
  run `git rm --cached -r . && git reset --hard`.

## 7. Report your result
Comment on issue #16 with your OS, chip (Intel / Apple Silicon), and whether `make check` printed 4 × OK.
