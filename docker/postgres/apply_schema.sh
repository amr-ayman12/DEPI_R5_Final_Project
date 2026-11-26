#!/bin/bash
# Applies the project DDL. Safe to run any number of times (all statements are idempotent).
# Used by docker-entrypoint-initdb.d on first start and by scripts/setup.ps1 afterwards.
set -euo pipefail
PGUSER="${POSTGRES_USER:-airflow}"
SQL_DIR="${SQL_DIR:-/sql}"
psql -v ON_ERROR_STOP=1 -U "$PGUSER" -d source_db -f "$SQL_DIR/01_source_db.sql"
for f in 02_ingest_watermark.sql 03_dq_and_marts.sql 04_dw_star_schema.sql; do
  psql -v ON_ERROR_STOP=1 -U "$PGUSER" -d feedback -f "$SQL_DIR/$f"
done
echo "schema applied"
