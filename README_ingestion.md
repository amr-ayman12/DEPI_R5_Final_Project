# Ingestion (Person 2)

Reads three sources, unifies them into the `bronze.feedback_raw` shape and writes Parquet, with a watermark so reruns do not duplicate data.

## Files

| Path | What it does |
|---|---|
| `jobs/ingest.py` | Main Spark job: CSV + mock API + Postgres (JDBC) -> bronze Parquet |
| `jobs/payload_builders.py` | Builds `raw_payload` (the 10 original Amazon review fields) for each source |
| `jobs/load_source_db.py` | Loads `source_data/db_source.jsonl` into `source.reviews` |
| `mock_api/main.py` | Mock FastAPI with pagination and `updated_after` filter (`requirements.txt` inside) |
| `source_data/` | `api_source.jsonl` (API data), `db_source.jsonl` (DB data) |
| `sample/data/csv/` | CSV source files |
| `data_prep/` | Scripts that prepared the sample and split it into the three sources |

## How the data was prepared

The sample is the first 5,000 lines of `data/raw/Magazine_Subscriptions.jsonl`. Source IDs are `MS-` + the original line number. The data is split into CSV 2,000 (MS-000001..002000), API 1,500 (MS-002001..003500) and DB 1,500 (MS-003501..005000). The scripts in `data_prep/` are meant to run in this order: `prepare_data.py`, `split_sources.py`, `prepare_csv.py`.

## Output

Bronze Parquet at `data/bronze/feedback_raw`, partitioned by `ingest_date`. `raw_payload` holds the 10 original fields with their original types, the same for all three sources.

## Watermark

`ingest.py` records, per source and run date, the time window it read, the row count and the status in `ingest.watermark` (DDL in `watermark.sql`, must exist before running).

- Each run reads rows updated after the end of the last successful earlier run, up to the end of `--date`.
- CSV and API are filtered by `source_updated_at`, the DB by `loaded_at`.
- The watermark is recorded only after the Parquet write and the read-back check pass. A failed run records nothing, so a rerun starts from the same point.
- Rerunning the same date replaces that day's partition (dynamic partition overwrite), so no duplicates.
- A day with no new rows writes no files and records 0 rows.

## Running

1. Start the mock API on the host so the Spark container can reach it:
   `py -3.11 -m uvicorn mock_api.main:app --host 0.0.0.0 --port 8000`
   (install `mock_api/requirements.txt` first)
2. Run the job:
   `docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/project/jobs/ingest.py --date 2026-11-01`

The API is read at `host.docker.internal:8000` by default (Docker Desktop); change it with `--api-url`. If the API is down after 3 retries the job exits with code 1.

## Notes

The bronze schema is defined inside `ingest.py` until `common/schemas.py` is available.