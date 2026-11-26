# Implementation decisions and resolved discrepancies

Priority used to resolve conflicts (as instructed): latest explicit instructions â†’ final
architecture image (`WhatsApp Image 2026-11-13 at 10.22.55 PM.jpeg`) â†’ official requirements â†’
voice recordings â†’ project plan PDF (`Ø®Ø·Ø© Ù…Ø´Ø±ÙˆØ¹ Customer Feedback Pipeline.pdf`) â†’ existing GitHub code.

## Requirements inventory (sources read)

| Source | What it contributed |
|---|---|
| Architecture image (mandatory) | 6 layers: Data Sources (CSV, API, Support DB) â†’ Extraction (Python) â†’ Processing (Spark: cleaning, dedupe, normalisation) â†’ AI (Hugging Face: tokenisation, sentiment) â†’ Data Modeling (PostgreSQL star schema: dim_product, dim_date, dim_category, dim_sentiment, fact_customer_feedback) â†’ Serving (Power BI); Airflow orchestration; Docker infrastructure |
| Plan PDF | Team roles (6), schema contract per layer, repo layout, Parquet Bronze/Silver/Gold partitioned by `ingest_date`, DQ results in `dq.check_results`, `mart.summary_*`, Streamlit + Plotly dashboard, model `cardiffnlp/twitter-roberta-base-sentiment-latest` (DistilBERT SST-2 as lighter fallback), `maxRecordsPerBatchâ‰ˆ500`, 1â€“2 workers, 5k sample for development, â‰¥100k final run, every job runnable with `spark-submit jobs/<name>.py --date YYYY-MM-DD`, SparkSubmitOperator |
| Voice note 1 (2026-11-25 17:05, transcribed locally with faster-whisper) | The big file has ~71k rows; the team develops on 5,000 rows split into **DB, API and CSV**, and at the end applies everything to the big file |
| Voice note 2 (2026-11-25 17:14) | The API is a **Mock API built with FastAPI on the team's own data** (no external API); the engineer said either is acceptable, so it was kept |
| GitHub `main` + branches `ingestion-person2`, `feature/text-Processing`, `feature/enrich` | Branches are linear; `feature/enrich` contains all work. Existing: compose (Airflow 2.10.4, Spark 3.5.3, Postgres 16.4), ingest job with watermark, mock API, data prep, clean job + tests, enrich + retry jobs + tests, SQL schema. Missing: common/, dq_checks, aggregate, DAG, dashboard, LLM job, star schema, docs, scripts |

Transcripts: `docs/voice_transcripts/`. Nothing was sent to an external transcription service.

## Decisions

| # | Topic | Conflict / gap | Decision |
|---|---|---|---|
| 1 | Serving layer | Image: Power BI; PDF: Streamlit | **Both.** Power BI report on the PostgreSQL star schema is the mandatory deliverable (`powerbi/`); the Streamlit + Plotly app from the PDF is kept as an additional web dashboard. |
| 2 | Data modeling | Image: star schema; PDF: summary marts only | **Both**, consistent: `dw` star schema (grain = one successfully scored review) **and** `mart.*` summaries, all computed from the same Spark SQL base view `scored`. A warehouse DQ stage proves mart totals = fact rows. |
| 3 | Where records live | PDF: only summaries go to Postgres | Bronze/Silver/Gold stay Parquet (record-level history). The star schema needs record-level facts, so the fact table holds the scored reviews (required by the image). The old PG tables `bronze.*`, `silver.*`, `gold.*` from the team's first DDL were never written by any job; the file is kept as `sql/legacy_schema_reference.sql`. |
| 4 | Source vs analytics DB | Original: everything in database `feedback` | Source system moved to its own database `source_db` (`source.reviews`); warehouse/DQ/marts/watermarks in `feedback`; Airflow metadata in `airflow`. Same PostgreSQL server, logically isolated. |
| 5 | Dataset split | â€” | Kept the team's split exactly: 5,000-row sample, CSV 2,000 (MS-000001â€“002000), API 1,500 (MS-002001â€“003500), DB 1,500 (MS-003501â€“005000) = 40/30/30, contiguous. |
| 6 | Full-size run | PDF: â‰¥100k rows; voice note: "the big data" (~71k) | The team's chosen category file has **71,497 lines (71,496 valid reviews + 1 malformed)**; no larger dataset was downloaded (instruction: do not download unnecessarily). The full profile (`setup.ps1 -DataProfile full`) applies the same 40/30/30 rule to all lines. 100k cannot be reached with this file; this is reported as a gap. |
| 7 | Malformed line | Line 1 of the raw file is corrupted (`"Gre{atâ€¦`), but the committed team sample contains a repaired copy as MS-000001 in CSV | Sample files kept as committed by the team. In the full profile a malformed line can only be represented by the DB source (`raw_line`), so `build_sources.py` routes it there and cleaning rejects it as `malformed_record`. |
| 8 | Category | `main_category` is "Magazine Subscriptions" for 3,390/3,391 products â†’ useless for analysis | `silver/products.subcategory` = Amazon `categories[1]` (e.g. "Cooking, Food & Wine"), falling back to main_category. `dim_category.category_name` = subcategory, `parent_category` = main_category. Silver `feedback_clean.category` keeps the original meaning (main_category) â€“ no contract change. |
| 9 | Brand / product name | Image asks for product_name, brand "where available" | `product_name` = meta `title`, `brand` = meta `store` (publisher), NULL when absent (181 products). Nothing invented. |
| 10 | Silver dedupe across days | Original dedupe only within one batch | `clean.py` also anti-joins `feedback_id`s already present in other Silver partitions (counted as duplicates), so Silver is unique across batches. Independent reviews with identical text by different users/products are kept (feedback_id includes product_id and user_id). |
| 11 | CSV reader | Original used Python `csv` | Requirement says PySpark: `read_csv_rows_spark` (explicit schema, multiLine, quote escaping). A unit test proves byte-identical payloads vs. the Python reader on the committed files. |
| 12 | Mock API | Ran on the Windows host | Containerised (`mock-api` service). Added `/health`, `/reviews/{id}`, `updated_before`, cursor paging, 422 validation, optional `API_FAILURE_RATE` 503 simulation. Original response contract unchanged. |
| 13 | Model failure policy | â€” | Per-record errors â†’ Gold `status='failed'` + dead-letter; `retry_failed.py` (max 3 attempts). If > `ENRICH_MAX_FAILURE_RATE` (50%) of a batch (â‰¥20 rows) fail, or the model cannot load, the job fails instead of publishing an all-failed batch. |
| 14 | Fact grain | â€” | One row per review with Gold `status='ok'`. Failed inferences are counted in `mart.summary_processing` and kept in Gold. |
| 15 | Idempotency | â€” | Bronze/Silver: dynamic partition overwrite of `ingest_date`; Gold: overwrite of `batch_id` partition; watermarks advance only after a verified write; warehouse: staging tables + one transaction (dimension upserts on natural keys, fact upsert + delete of stale rows of the batch, full mart refresh); DQ results upsert on (run_id, stage, check_name). |
| 16 | Airflow â†” Spark | â€” | SparkSubmitOperator in client mode: driver in `airflow-scheduler` (hostname used as `spark.driver.host`), executors on the standalone worker. Both images use Python 3.10 (pandas_udf requires identical versions). |
| 17 | Host Java/Spark/Python | Host has Java 25 + Python 3.13 + PySpark 4.x; JAVA_HOME points to a missing jdk-24 | Not used and not changed. Spark 3.5.3 + Java 17 + Python 3.10 run in Docker, which avoids the Java 25/PySpark incompatibilities. |
| 18 | LLM extension | Optional | `jobs/llm_extract.py` (LangChain + Pydantic + Ollama, `qwen2.5:0.5b` â‰ˆ 400 MB) behind the DAG parameter `run_llm` (default false) and compose profile `llm`; it can never block the core path. |
| 19 | Mock API pinned versions | `fastapi==0.163.1` requires Python â‰¥ 3.11 | API/dashboard images use `python:3.12-slim`; the team's pins kept. |

