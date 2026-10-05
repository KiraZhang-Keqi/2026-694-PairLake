-- Runs only on the first start with an empty pgdata volume.
-- The `pairlake` database is created by POSTGRES_DB; this adds Airflow's metadata DB.
CREATE DATABASE airflow;
