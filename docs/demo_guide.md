# Demo guide (≈ 15 minutes)

1. **Architecture** (Person 1) – show `docs/architecture.png` next to the original image; `scripts\start.ps1`; `docker compose ps`.
2. **Sources** (Person 2) – Swagger http://localhost:8000/docs → `GET /reviews?page=1&page_size=5`; CSV files in `sample/data/csv`;
   DBeaver → `source_db.source.reviews`.
3. **Run** (Person 1) – `scripts\run-pipeline.ps1 -Date 2026-11-07` (or Airflow UI → feedback_etl → Trigger with a date);
   show the Grid view and a SparkSubmit log; Spark UI http://localhost:8081 shows the application on the worker.
4. **Bronze/Silver** (Persons 2, 3) – `scripts\inspect-lake.ps1`; explain rejection reasons and dedupe numbers.
5. **AI** (Person 4) – Gold sample with probabilities; `reports/tests/inference-failure-retry.txt` for dead-letter/retry.
6. **Quality** (Person 5) – `SELECT * FROM dq.check_results ORDER BY checked_at DESC` ; warehouse ERD `docs/database_erd.png`.
7. **Dashboards** (Person 6) – Power BI report (refresh), Streamlit http://localhost:8501 with filters.
8. **Idempotency** – run the same date again; counts in `scripts\status.ps1` stay identical.
9. **Tests** – `scripts\test.ps1` (unit + live integration).
