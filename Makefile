.PHONY: up down reset logs check smoke

# create .env from the template the first time
.env:
	cp .env.example .env

up: .env
	docker compose up -d --build

down:
	docker compose down

# WARNING: deletes all Postgres and MinIO data
reset:
	docker compose down -v

logs:
	docker compose logs -f --tail=100

# #17: Postgres, MinIO, Spark, DuckDB -> 4 x OK
check:
	docker compose exec airflow-scheduler python /opt/airflow/scripts/healthcheck.py

# #14: spark-submit writes/reads s3a://lake/tmp/
smoke:
	docker compose exec airflow-scheduler spark-submit /opt/airflow/scripts/spark_s3a_smoke.py
