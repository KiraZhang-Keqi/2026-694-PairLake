.PHONY: up down reset logs ps check smoke meta warehouse curated impact summaries demo-data demo dashboard
.PHONY: up down reset logs ps check smoke meta bench-row-col idempotency-june idempotency-backfill failure-tests

COMPOSE = docker compose -f infra/docker-compose.yml

# create .env from the template the first time
infra/.env:
	cp infra/.env.example infra/.env

up: infra/.env
	$(COMPOSE) up -d --build

down:
	$(COMPOSE) down

# WARNING: deletes all Postgres and MinIO data
reset:
	$(COMPOSE) down -v

logs:
	$(COMPOSE) logs -f --tail=100

ps:
	$(COMPOSE) ps

# #17: Postgres, MinIO, Spark, DuckDB -> 4 x OK
check:
	$(COMPOSE) exec airflow-scheduler python /opt/airflow/scripts/healthcheck.py

# #14: spark-submit writes/reads s3a://lake/tmp/
smoke:
	$(COMPOSE) exec airflow-scheduler spark-submit /opt/airflow/scripts/spark_s3a_smoke.py

# #50: partition pruning + sort-based row-group skipping (DuckDB) -> experiments/partitioning/results/
#      make bench-partitioning ARGS="--copies 10 --runs 3"
.PHONY: bench-partitioning
bench-partitioning:
	$(COMPOSE) exec -T airflow-scheduler python experiments/partitioning/bench.py $(ARGS)

# #24: create/upgrade the meta schema (idempotent; init.sql only runs on an empty volume)
#      and register every contract dataset in meta.dataset_registry
meta:
	$(COMPOSE) exec -T postgres sh -c 'psql -q -v ON_ERROR_STOP=1 -U "$$POSTGRES_USER" -d "$$POSTGRES_DB"' < warehouse/meta_ddl.sql
	$(COMPOSE) exec -T airflow-scheduler python -m dq.meta_log register

# #32: create/upgrade the DuckDB warehouse (/opt/warehouse/pairlake.duckdb) and load the dimensions (idempotent)
warehouse:
	$(COMPOSE) exec -T airflow-scheduler python warehouse/init_db.py

# #44: curated pair results of one variant -> fact_pair_* (idempotent):  make curated VARIANT=yf_clean_survivors
curated:
	$(COMPOSE) exec -T airflow-scheduler python warehouse/load_curated.py --variant $(VARIANT)

# #73: cross-source reconciliation (Tiingo vs. yfinance) -> meta.dq_check_results; run before `make impact`
.PHONY: source-check scenario-report
source-check:
	$(COMPOSE) exec -T airflow-scheduler python -m dq.source_check $(ARGS)

# #53/#72/#73/#76: before/after evidence of one scenario -> experiments/scenarios/<name>/results/  (S=split|source|survivorship|hero)
scenario-report:
	$(COMPOSE) exec -T airflow-scheduler python experiments/scenarios/report.py $(S)

# #69: DQ issue -> affected pairs -> verdict change, every scenario in config/scenarios.yml
impact:
	$(COMPOSE) exec -T airflow-scheduler python -m dq.impact

# #46: snapshot meta + rebuild the dashboard summary tables (with query timings)
summaries:
	$(COMPOSE) exec -T airflow-scheduler python warehouse/refresh_summaries.py --bench

# share the lake + DuckDB as one file in data/snapshots/ (processed data from 2022-01-01; see docs/dataset_sizes.md)
#      make snapshot-export   |   make snapshot-restore FILE=data/snapshots/pairlake.tar ARGS=--force
.PHONY: snapshot-export snapshot-restore
snapshot-export:
	$(COMPOSE) exec -T airflow-scheduler python warehouse/snapshot.py export --out /opt/airflow/data/snapshots/pairlake.tar $(ARGS)

snapshot-restore:
	$(COMPOSE) exec -T airflow-scheduler python warehouse/snapshot.py restore /opt/airflow/$(FILE) $(ARGS)

# #9: mock pair results in /opt/warehouse/demo.duckdb, so the dashboard runs before #39-#43 land
demo-data:
	$(COMPOSE) exec -T airflow-scheduler python warehouse/mock_data.py

# Isolated synthetic demo; does not start the Airflow/Spark DAG or use the shared warehouse.
demo:
	PAIRLAKE_ENV_FILE=.env.example docker compose --env-file infra/.env.example -f infra/docker-compose.yml -p pairlake-issue60-demo run --rm --build demo-generator
	PAIRLAKE_ENV_FILE=.env.example docker compose --env-file infra/.env.example -f infra/docker-compose.yml -p pairlake-issue60-demo up -d --build demo-dashboard
	@echo "Synthetic demo: http://localhost:8502/#/stories/hero"

# rebuild + restart only the dashboard service (http://localhost:8501)
dashboard:
	$(COMPOSE) up -d --build dashboard
# #49: row store (PostgreSQL) vs. column store (DuckDB) on fact_daily_price -> experiments/row_vs_column/results/
#      make bench-row-col ARGS="--securities 500 --years 5"   |   ARGS="--source warehouse" once #37 is loaded
bench-row-col:
	$(COMPOSE) exec -T airflow-scheduler python experiments/row_vs_column/bench.py $(ARGS)

# #56: broadcast vs. shuffle join of processed/prices with dim_security -> experiments/joins/results/
#      needs `make warehouse`;  make bench-joins ARGS="--scale 2 --runs 3"
.PHONY: bench-joins
bench-joins:
	$(COMPOSE) exec -T -e PYTHONPATH=/opt/airflow airflow-scheduler python experiments/joins/bench.py $(ARGS)

# #36: rerun and backfill count evidence
idempotency-june:
	$(COMPOSE) exec -T airflow-scheduler python experiments/idempotency/count_rows.py --date 2024-06-10 --label rerun --output experiments/idempotency/counts.csv

idempotency-backfill:
	$(COMPOSE) exec -T airflow-scheduler airflow dags backfill -s 2024-05-01 -e 2024-05-31 pairlake_daily
	$(COMPOSE) exec -T airflow-scheduler python experiments/idempotency/count_rows.py --start 2024-05-01 --end 2024-05-31 --label backfill --output experiments/idempotency/counts.csv

# #38: focused fault-injection unit tests
failure-tests:
	python -m unittest tests.test_failure_handling tests.test_idempotency_counts -v

# #52: data skew in pair generation (size-aware partitions, salting) -> experiments/skew/results/
#      make bench-skew ARGS="--start 2021-01-01 --end 2021-12-31 --runs 1"
# #57: rolling z-score, DuckDB SQL window functions vs. Spark -> experiments/window_functions/results/
.PHONY: bench-window
bench-window:
	$(COMPOSE) exec -T -e PYTHONPATH=/opt/airflow airflow-scheduler python experiments/window_functions/bench.py $(ARGS)

.PHONY: bench-skew
bench-skew:
	$(COMPOSE) exec -T -e PYTHONPATH=/opt/airflow airflow-scheduler python experiments/skew/bench.py $(ARGS)
