-- Runs once, on the first start of an empty Postgres volume (docker-entrypoint-initdb.d).
-- "airflow" (Airflow metadata) is created by POSTGRES_DB. Here we add:
--   source_db : the "Customer Support Database" (source system)
--   feedback  : the analytical database (watermarks, DQ, marts, star schema)
-- The table DDL itself lives in /sql and is applied by scripts/apply_sql.sh
-- (also run by the Airflow DAG task "ensure_database_schema"), so it can be re-applied safely.
CREATE DATABASE source_db;
CREATE DATABASE feedback;
