# Sentiment enrichment

After building the Spark image, each developer downloads the model once:

```powershell
docker compose exec spark-worker python3 /opt/project/jobs/download_model.py
docker compose exec spark-worker python3 /opt/project/jobs/check_model.py
```

The model lives under the mounted project directory in `models/roberta-sentiment`.
Keep that directory out of Git. Spark loads it locally on each Python process.

After ingestion and cleaning have produced Silver for the selected date:

```powershell
docker compose exec spark-master /opt/spark/bin/spark-submit --master "local[2]" /opt/project/jobs/peek_silver.py
docker compose exec spark-master /opt/spark/bin/spark-submit --master "local[2]" /opt/project/jobs/enrich.py --date 2026-11-01
```

The job filters by Silver's `ingest_date` and replaces the corresponding `batch_id`
partition under `data/gold/feedback_enriched`. The output uses the ten columns
in `gold.feedback_enriched` in `sql/schema.sql`. This stage writes successful
predictions. Failure handling will be added in the next stage.
