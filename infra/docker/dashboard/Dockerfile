FROM python:3.11-slim

# #9 dashboard: FastAPI (dashboard/server.py) serves a JSON API over the DuckDB summary tables and the static web app
# (dashboard/web). psycopg2: the pipeline page (#48) reads the meta schema live. Versions pinned on purpose.
RUN pip install --no-cache-dir "fastapi==0.115.6" "uvicorn==0.34.0" "duckdb==2.0.0" "pandas==3.0.6" \
        "psycopg2-binary==2.9.10"

# Same owner as in the Airflow image, whichever container creates the volume first
RUN mkdir -p /opt/warehouse && chown 50000:0 /opt/warehouse && chmod 775 /opt/warehouse

WORKDIR /opt/dashboard
EXPOSE 8501
# --reload: dashboard/ is bind-mounted, so code edits apply without a rebuild
CMD ["uvicorn", "server:app", "--host", "0.0.0.0", "--port", "8501", "--reload", "--reload-dir", "/opt/dashboard"]
