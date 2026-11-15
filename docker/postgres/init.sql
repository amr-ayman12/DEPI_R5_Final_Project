-- Runs once, on the first start of an empty Postgres volume.
-- "airflow" DB is created by POSTGRES_DB; here we add the project DB.
CREATE DATABASE feedback;

\c feedback
CREATE SCHEMA IF NOT EXISTS dq;    -- dq.check_results (Person 5)
CREATE SCHEMA IF NOT EXISTS mart;  -- mart.summary_* (Person 5)
