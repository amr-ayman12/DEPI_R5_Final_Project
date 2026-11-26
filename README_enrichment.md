# Sentiment enrichment

After building the Spark image, each developer downloads the model once:

```powershell
docker compose exec spark-worker python3 /opt/project/jobs/download_model.py
docker compose exec spark-worker python3 /opt/project/jobs/check_model.py
```

The model lives under the mounted project directory in `models/roberta-sentiment`.
Keep that directory out of Git. Spark loads it locally on each Python process.
Budget roughly 500 MB of model weights per active Python process, plus inference
overhead. Executor cores and concurrent partition tasks affect peak memory.
On the development Docker Desktop setup, a `local[2]` run for 715 rows with
Airflow running peaked at 1,263 MiB for `spark-master` and 2,143 MiB across
Spark, Airflow, and Postgres, based on 24 `docker stats` samples.
Set `ENRICH_MAX_LENGTH` to a token limit from 1 to 512 (default 128). On a
cluster, pass it to workers via `--conf spark.executorEnv.ENRICH_MAX_LENGTH=128`.

After ingestion and cleaning have produced Silver for the selected date:

```powershell
docker compose exec spark-master /opt/spark/bin/spark-submit --master "local[2]" /opt/project/jobs/peek_silver.py
docker compose exec spark-master /opt/spark/bin/spark-submit --master "local[2]" /opt/project/jobs/enrich.py --date 2026-11-01
docker compose exec spark-master /opt/spark/bin/spark-submit --master "local[2]" /opt/project/jobs/retry_failed.py --date 2026-11-01
```

The job filters by Silver's `ingest_date` and replaces the corresponding `batch_id`
partition under `data/gold/feedback_enriched`. The output uses the ten columns
in `gold.feedback_enriched` in `sql/schema.sql`. This stage writes successful
predictions and retains failed rows with null scores. Failure details are written
after the enriched rows under `data/gold/inference_failures`, in the same batch.

For the Docker Spark standalone cluster, submit from `spark-master` and run
the two jobs in this order for the same date:

```powershell
docker compose exec -T spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.driver.host=spark-master --conf spark.executorEnv.PYTHONPATH=/opt/project --conf spark.cores.max=1 /opt/project/jobs/enrich.py --date 2026-11-01
docker compose exec -T spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.driver.host=spark-master --conf spark.executorEnv.PYTHONPATH=/opt/project --conf spark.cores.max=1 /opt/project/jobs/retry_failed.py --date 2026-11-01
```

The driver host above is for submissions made inside `spark-master`. For an
Airflow submission, use a driver address reachable from the Spark worker.
`spark.cores.max=1` limits concurrent model copies in this development setup.

Retry a batch with `jobs/retry_failed.py --date YYYY-MM-DD` via Spark. The
initial enrichment counts as attempt one. Retrying stops at three attempts,
and recovered rows leave the failure dataset. Schedule enrichment and retry
in sequence in Airflow (`enrich >> retry`). Empty and whitespace-only
reviews fail before model inference and stay failed at the attempt limit.
Transient failures may recover on retry. Parquet directory swaps across the two datasets
are not a single transaction, so concurrent readers can observe publication
in progress. A hard interruption may require restoring the original partition
directories from the hidden `.retry-*` staging directory.

In batch `b20261101`, three five-star reviews classified as negative
expressed sadness that the magazine was discontinued, disappointment that it
was a four-page pamphlet, and a request to cancel despite praise in the title.
Star ratings and text sentiment can capture different things.

`jobs/udf_test.py` contains the shared production scoring code used by
enrichment and retry, and can also be run as a smoke check. Confidence is
the highest class probability. Ties prefer negative, then neutral, then positive.
Unit tests use a mock model for scoring failure cases.

Run the enrichment unit tests from the Spark image:

```powershell
docker compose exec -T spark-master sh -c 'cd /opt/project && PYTHONPATH=/opt/project:/opt/spark/python:$(echo /opt/spark/python/lib/py4j-*.zip) python3 -m pytest tests/test_enrich.py -q'
```
