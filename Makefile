.PHONY: up down reset logs ps check smoke meta bench-row-col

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

# #24: create/upgrade the meta schema (idempotent; init.sql only runs on an empty volume)
#      and register every contract dataset in meta.dataset_registry
meta:
	$(COMPOSE) exec -T postgres sh -c 'psql -q -v ON_ERROR_STOP=1 -U "$$POSTGRES_USER" -d "$$POSTGRES_DB"' < warehouse/meta_ddl.sql
	$(COMPOSE) exec -T airflow-scheduler python -m dq.meta_log register

# #49: row store (PostgreSQL) vs. column store (DuckDB) on fact_daily_price -> experiments/row_vs_column/results/
#      make bench-row-col ARGS="--securities 500 --years 5"   |   ARGS="--source warehouse" once #37 is loaded
bench-row-col:
	$(COMPOSE) exec -T airflow-scheduler python experiments/row_vs_column/bench.py $(ARGS)
