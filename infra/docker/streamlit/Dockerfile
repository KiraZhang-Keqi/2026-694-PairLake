FROM python:3.11-slim

RUN pip install --no-cache-dir streamlit duckdb pandas

# Pre-install DuckDB's S3 extension so it works offline
RUN python -c "import duckdb; duckdb.sql('INSTALL httpfs')"

# Same owner as in the Airflow image, whichever container creates the volume first
RUN mkdir -p /opt/warehouse && chown 50000:0 /opt/warehouse && chmod 775 /opt/warehouse

WORKDIR /opt/dashboard
EXPOSE 8501
CMD ["streamlit", "run", "app.py", "--server.address=0.0.0.0", "--server.port=8501", "--server.headless=true"]
