# AI-Enhanced Customer Feedback Data Pipeline

A company receives thousands of free-text customer reviews. This project ingests them from
**three sources (CSV, REST API, support database)**, stores them raw (**Bronze**), cleans and
de-duplicates them with **Apache Spark** (**Silver**), adds **sentiment, confidence and class
probabilities** with the Hugging Face model `cardiffnlp/twitter-roberta-base-sentiment-latest`
(**Gold**), runs **data-quality checks** after every stage, models the result as a
**PostgreSQL star schema** + summary marts, and serves it in **Power BI** and a **Streamlit**
dashboard. **Apache Airflow** orchestrates everything; **Docker** runs everything.

![architecture](docs/architecture.png)

## Technologies (all pinned, all in Docker)
Spark 3.5.3 (Java 17, Python 3.10) · Airflow 2.10.4 + SparkSubmitOperator · PostgreSQL 16.4 + JDBC 42.7.4 ·
PyTorch 2.5.1 (CPU) + Transformers 4.46.3 · FastAPI · Streamlit 1.41 + Plotly · pytest ·
LangChain + Pydantic + Ollama (optional) · Power BI Desktop (Windows).

## Dataset
Amazon Reviews 2023 (McAuley Lab), category **Magazine_Subscriptions**: `data/raw/Magazine_Subscriptions.jsonl`
(71,497 lines = 71,496 reviews + 1 deliberately malformed line) and `meta_Magazine_Subscriptions.jsonl` (3,391 products).

| Profile | CSV | Mock API | Source DB | Total |
|---|---|---|---|---|
| `sample` (team split, development) | 2,000 (MS-000001–002000) | 1,500 (MS-002001–003500) | 1,500 (MS-003501–005000) | 5,000 |
| `full` (same 40/30/30 rule) | 28,597 | 21,449 | 21,451 (incl. malformed line) | 71,497 |

`source_updated_at` (synthetic, 2026-11-01 … 2026-11-07) drives the incremental watermarks,
so each daily run date receives ~1/7 of the data.

## Layers and jobs
| Step | Job (`spark-submit jobs/<job>.py --date YYYY-MM-DD`) | Output |
|---|---|---|
| Ingest | `ingest.py` – PySpark CSV reader, HTTP API paging with retries, JDBC; watermark per source | `bronze/feedback_raw` (Parquet, `ingest_date`) |
| DQ | `dq_checks.py --stage bronze` | `dq.check_results` |
| Clean | `clean.py` – 8 validation rules, HTML/URL/Unicode/whitespace cleaning, feedback_id + text_hash, dedupe | `silver/feedback_clean`, `silver/feedback_rejected`, `silver/products` |
| DQ | `--stage silver` | |
| Enrich | `enrich.py` – pandas_udf, tokenizer (padding/truncation, max 128 tokens), batched CPU inference, softmax | `gold/feedback_enriched`, `gold/inference_failures` |
| Retry | `retry_failed.py` – re-scores dead-letter rows, max 3 attempts | Gold updated |
| DQ | `--stage gold` | |
| Load | `aggregate.py` – Spark SQL → star schema + marts via JDBC staging + one transaction | `dw.*`, `mart.*` |
| DQ | `--stage warehouse` | |
| LLM (optional) | `llm_extract.py` – product / issue_type / complaint / requested_action | `gold/llm_extraction`, `mart.llm_extraction` |

Schemas: `common/schemas.py` (single contract). Details: [docs/data_dictionary.md](docs/data_dictionary.md),
ERD: [docs/database_erd.png](docs/database_erd.png), decisions: [docs/implementation_decisions.md](docs/implementation_decisions.md).

## Requirements (Windows)
Docker Desktop (WSL2 backend) with ≥ 8 GB for containers and ~15 GB disk. Power BI Desktop for the report.
Nothing else on Windows: Spark, Java, Python, Airflow, PostgreSQL all run in containers.

## Run it
```powershell
powershell -ExecutionPolicy Bypass -File scripts\check-environment.ps1
powershell -ExecutionPolicy Bypass -File scripts\setup.ps1            # first time: builds images, model, source DB
powershell -ExecutionPolicy Bypass -File scripts\start.ps1
powershell -ExecutionPolicy Bypass -File scripts\run-pipeline.ps1 -Date 2026-11-07
powershell -ExecutionPolicy Bypass -File scripts\status.ps1
powershell -ExecutionPolicy Bypass -File scripts\test.ps1
powershell -ExecutionPolicy Bypass -File scripts\stop.ps1             # keeps all data
```
Full dataset: `scripts\reset-outputs.ps1 -Force` then `scripts\setup.ps1 -DataProfile full -SkipBuild`, `scripts\start.ps1`, run the pipeline.
A desktop folder **Customer Feedback Pipeline** holds shortcuts for all of these.

## Local URLs
| Service | URL |
|---|---|
| Airflow (admin / admin) | http://localhost:8080 |
| Spark master / worker | http://localhost:8081 / http://localhost:8082 |
| Mock API Swagger | http://localhost:8000/docs |
| Streamlit dashboard | http://localhost:8501 |
| PostgreSQL | localhost:5432, user `airflow`, password `airflow`, databases `feedback` (warehouse) and `source_db` |

## Inspect the data
* Bronze/Silver/Gold live in the Docker volume `feedback-pipeline_lake`. `scripts\inspect-lake.ps1` prints counts and samples;
  `scripts\export-lake.ps1` copies the Parquet files to `data\lake_export\` for viewing on Windows.
* Star schema: DBeaver/psql → `feedback.dw.*`, `dw.v_feedback`; DQ: `dq.check_results`; runs: `dq.pipeline_runs`.
* Power BI: see [powerbi/README_PowerBI.md](powerbi/README_PowerBI.md).

## Data quality
44 checks (bronze 10, silver 12, gold 15, warehouse 7): schema contract, nulls in keys, valid sources/ratings/dates/sentiments,
uniqueness (also across days), probabilities in [0,1] summing to 1, confidence = max prob, label = argmax, Gold↔Silver
referential integrity, dead-letter reconciliation, fact = Gold ok rows, mart totals = fact. Critical failures fail the Airflow task
after the results are stored; warnings are only stored.

## Idempotency and failures
Daily partitions are replaced (dynamic overwrite), watermarks only advance after a verified write, warehouse loads are upserts in a
single transaction. Per-record model errors go to the dead-letter dataset and are retried; a batch where > 50 % fails, or a model
that cannot load, fails the task. The mock API can simulate 503 errors (`API_FAILURE_RATE`), handled by exponential-backoff retries.

## Results, tests, performance
See [reports/FINAL_REPORT.md](reports/FINAL_REPORT.md) (measured numbers) and `reports/tests/`.

## Limitations
* The chosen category has 71,497 lines; the 100k target of the plan cannot be reached without adding another category.
* The sentiment model was trained on tweets; star rating and text sentiment sometimes disagree (e.g. 5-star reviews regretting
  that a magazine was discontinued are negative).
* CPU inference (~25–30 reviews/s on 4 cores) dominates runtime.
* Power BI Desktop refresh is manual (no gateway); the `.pbix` must be saved once from the generated `.pbip`.

## Troubleshooting
* *Docker engine not running* → open Docker Desktop (start.ps1 does it). *Port busy* → change it in `.env`.
* *Task failed in Airflow* → Airflow UI → task → Logs; rerun with `run-pipeline.ps1 -Date <same date>` (safe).
* *Out of memory* → lower `SPARK_WORKER_CORES` / `SPARK_WORKER_MEMORY` in `.env`, then `scripts\start.ps1`.
