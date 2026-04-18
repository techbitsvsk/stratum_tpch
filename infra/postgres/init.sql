-- Airflow metadata store
CREATE DATABASE airflow_meta;

-- Nessie version store
CREATE DATABASE nessie;

-- Marquez lineage store
CREATE DATABASE marquez;

-- Grant all privileges to postgres superuser
GRANT ALL PRIVILEGES ON DATABASE airflow_meta TO postgres;
GRANT ALL PRIVILEGES ON DATABASE nessie TO postgres;
GRANT ALL PRIVILEGES ON DATABASE marquez TO postgres;
