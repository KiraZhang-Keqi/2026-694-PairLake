.PHONY: up down reset logs ps check smoke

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
