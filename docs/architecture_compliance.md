# Architecture compliance (final architecture image)

| Component (image) | Required technology | Before (GitHub) | Implementation | Integration | Tests | Evidence |
|---|---|---|---|---|---|---|
| Customer Reviews CSV | CSV files | sample CSVs | `sample/data/csv` (full: `data/sources/full/csv`), PySpark reader | ingest task | unit (parity with csv module, window) | Bronze `source=csv` rows; DQ per-source reconciliation |
| Feedback API | REST API | FastAPI mock on host | `mock_api/main.py` in container `mock-api` | HTTP paging from ingest | `tests/test_mock_api.py`, live test | `/docs`, `/health`, Bronze `source=api` |
| Support Database | DB | loader script | `source_db.source.reviews` + JDBC reader | ingest task | live test | Bronze `source=jdbc` |
| Extraction Layer | Python | ingest.py | `jobs/ingest.py` + watermarks | DAG `ingest` | `tests/test_ingest.py` | `ingest.watermark`, `dq.check_results` stage bronze |
| Raw Data (Bronze) | Parquet | yes | `/opt/lake/bronze/feedback_raw` | – | DQ bronze (10 checks) | |
| Data Cleaning / Deduplication / Text Normalization | Apache Spark | clean.py | `jobs/clean.py` (+ cross-batch dedupe) | DAG `clean` | `tests/test_clean.py`, unit | DQ silver (12 checks) |
| Cleaned Data (Silver) | Parquet | yes | `/opt/lake/silver/*` | – | live test | |
| Tokenization / Sentiment Analysis | Hugging Face | enrich.py | `jobs/enrich.py` + `jobs/udf_test.py` (pandas_udf) | DAG `enrich`, `retry_failed` | `tests/test_enrich.py`, forced-failure check | DQ gold (15 checks) |
| Enriched Data (Gold) | Parquet | yes | `/opt/lake/gold/*` | – | live test | |
| Dim Product / Date / Category / Sentiment, Fact Customer Feedback | PostgreSQL | **missing** | `sql/04_dw_star_schema.sql`, `jobs/aggregate.py` | DAG `load_warehouse` | unit (aggregations), live (FK, totals) | DQ warehouse (7 checks) |
| Power BI Dashboard | Power BI | **missing** | `powerbi/CustomerFeedback.pbip` (model + DAX + report) | PostgreSQL `localhost:5432/feedback` | refreshed in Power BI Desktop | `CustomerFeedback.pbix`, `reports/screenshots/powerbi_*.jpg` |
| Pipeline Orchestration | Apache Airflow | none | `dags/feedback_etl_dag.py` | all Spark jobs via SparkSubmitOperator | `tests/test_dag.py`; 8 successful DAG runs | Airflow UI grid |
| Infrastructure | Docker | partial compose | `docker-compose.yml`, 4 Dockerfiles | all services | `scripts/start.ps1` health checks | `docker compose ps` |
| (PDF) DQ between stages, dead-letter, marts, Streamlit, LLM | PySpark, Postgres, Streamlit, LangChain | partial | `dq_checks.py`, `retry_failed.py`, `mart.*`, `dashboard/`, `llm_extract.py` | DAG | unit + live | dashboard on :8501 |

The new diagram `docs/architecture.png` keeps the six layers and technologies of the
original image and adds the DQ stages, dead-letter retry and the Streamlit app.
