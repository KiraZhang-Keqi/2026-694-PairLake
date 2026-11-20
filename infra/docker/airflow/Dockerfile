FROM apache/airflow:2.9.3

# Java 17 for Spark (works on both Intel and Apple Silicon)
USER root
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless curl \
 && ln -s /usr/lib/jvm/java-17-openjdk-$(dpkg --print-architecture) /usr/lib/jvm/java-17 \
 && apt-get clean && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/java-17

# #15: mount point of the shared `warehouse` volume (DuckDB files); airflow user must write here
RUN mkdir -p /opt/warehouse && chown 50000:0 /opt/warehouse && chmod 775 /opt/warehouse

USER airflow
# Pin apache-airflow so pip does not upgrade it while installing the rest
RUN pip install --no-cache-dir \
      "apache-airflow==2.9.3" \
      "pyspark==3.5.*" duckdb yfinance s3fs pyarrow statsmodels pandas_market_calendars

# S3A jars (must match Hadoop 3.3.4 bundled with PySpark 3.5),
# copied into PySpark's own jars folder so every SparkSession picks them up
RUN JARS="$(python -c 'import os, pyspark; print(os.path.join(os.path.dirname(pyspark.__file__), "jars"))')" \
 && curl -fsSL -o "$JARS/hadoop-aws-3.3.4.jar" \
      https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar \
 && curl -fsSL -o "$JARS/aws-java-sdk-bundle-1.12.262.jar" \
      https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar

# Pre-install DuckDB's S3 extension so it works offline
RUN python -c "import duckdb; duckdb.sql('INSTALL httpfs')"
