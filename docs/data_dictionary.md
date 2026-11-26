# Data dictionary

## Parquet lake (Docker volume `feedback-pipeline_lake`, mounted at `/opt/lake`)

| Layer / dataset | Partition | Columns | Written by |
|---|---|---|---|
| bronze/feedback_raw | ingest_date | source (`csv`/`api`/`jdbc`), source_record_id (`MS-` + line no.), raw_payload (JSON text of the 10 original Amazon fields), raw_text (only for unparsable records), ingested_at, batch_id (`bYYYYMMDD`), ingest_date | ingest.py |
| silver/products | – | product_id (parent_asin), product_title, category (main_category), subcategory (categories[1]), store, average_rating, rating_number, price | clean.py |
| silver/feedback_clean | ingest_date | feedback_id = sha256(product_id\|user_id\|text_hash), source, source_record_id, product_id, category, user_id, review_date, rating 1–5, review_title, text_clean, text_hash = sha256(lower(text_clean)), verified_purchase, helpful_vote, batch_id | clean.py |
| silver/feedback_rejected | ingest_date | source, source_record_id, reason (malformed_record, missing_id, missing_product, unknown_product, empty_text, bad_date, future_date, bad_rating), batch_id | clean.py |
| gold/feedback_enriched | batch_id | feedback_id, sentiment, confidence (= max probability), prob_neg, prob_neu, prob_pos, model_name, processed_at, status (`ok`/`failed`) | enrich.py, retry_failed.py |
| gold/inference_failures | batch_id | feedback_id, error_message, attempts, last_attempt_at | enrich.py, retry_failed.py |
| gold/llm_extraction | batch_id | feedback_id, product, issue_type, complaint, requested_action, llm_model, extracted_at, status | llm_extract.py (optional) |

## PostgreSQL

| Database.schema.table | Purpose |
|---|---|
| source_db.source.reviews | Source system "Customer Support Database" (DB partition of the dataset; `loaded_at` drives the JDBC watermark) |
| feedback.ingest.watermark | Per source & run date: window_start, window_end, rows_read, status |
| feedback.dq.check_results | run_id, stage (bronze/silver/gold/warehouse), check_name, passed, details JSONB, checked_at, severity, run_date, failed_records |
| feedback.dq.pipeline_runs | One row per job execution: rows in/out, duration, status |
| feedback.dw.dim_product | product_key (surrogate), product_id, product_name, brand, category_name, average_rating, rating_number, price |
| feedback.dw.dim_date | date_key YYYYMMDD, full_date, day, month, month_name, quarter, year, day_of_week (ISO), day_name, is_weekend, year_month — contiguous calendar from first to last review |
| feedback.dw.dim_category | category_key, category_id (slug), category_name (Amazon sub-category), parent_category |
| feedback.dw.dim_sentiment | 1 negative, 2 neutral, 3 positive |
| feedback.dw.fact_customer_feedback | Grain: one successfully scored review. FKs to all 4 dims (date = review date), rating, confidence, 3 probabilities, model_name, processed_at, batch_id, ingest_date, source, review text |
| feedback.dw.v_feedback | Denormalised view of the star schema |
| feedback.mart.summary_product / _category / _store / _date / _sentiment | Spark SQL summaries (x sentiment); shares use the group's scored reviews as denominator; summary_date uses review month |
| feedback.mart.product_kpis / category_kpis | negative_rate = negative / scored reviews of the product (category) |
| feedback.mart.summary_processing | Per batch (ingest_date): silver, rejected, scored_ok, scored_failed, success_rate |
| feedback.mart.kpi_overview | Single KPI row for cards |
| feedback.mart.llm_extraction | Optional LLM output |
