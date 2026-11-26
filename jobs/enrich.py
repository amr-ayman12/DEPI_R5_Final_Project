"""AI enrichment (Person 4): Silver feedback -> Gold sentiment with a Hugging Face model.

Model: cardiffnlp/twitter-roberta-base-sentiment-latest (3 classes: negative/neutral/positive),
loaded lazily ONCE per Python worker (jobs/udf_test.py) from the shared local copy
(models/roberta-sentiment, downloaded by jobs/download_model.py). Inference runs inside a
pandas_udf (Arrow batches -> tokenizer with padding/truncation -> batched forward pass ->
softmax probabilities). Labels come from model.config.id2label, not from star ratings.

Per-record failures do not stop the run: the row is kept in Gold with status='failed'
and NULL scores, and is written to the dead-letter dataset gold/inference_failures
(retried by jobs/retry_failed.py). A system-wide problem (model missing, dependency
error, most records failing) fails the job instead of producing an all-failed "success".

Run: spark-submit jobs/enrich.py --date YYYY-MM-DD
"""

from __future__ import annotations

import argparse
import shutil
import sys
import time
from datetime import date
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))  # project root

from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql.functions import pandas_udf  # noqa: E402

from common import config  # noqa: E402
from jobs.udf_test import PROBABILITIES, SCHEMA, score_batches  # noqa: E402

DEFAULT_MODEL = config.SENTIMENT_MODEL_NAME


def with_sentiment(df):
    """confidence = highest class probability; ties prefer negative, then neutral."""
    return (df.withColumn("confidence", F.greatest(*PROBABILITIES))
            .withColumn("sentiment",
                        F.when(F.col("error").isNotNull(), F.lit(None).cast("string"))
                        .when(F.col("confidence") == F.col("prob_neg"), "negative")
                        .when(F.col("confidence") == F.col("prob_neu"), "neutral")
                        .otherwise("positive")))


def check_failure_rate(total: int, failed: int, max_rate: float, min_rows: int = 20) -> None:
    """Raise when so many records failed that the problem is systemic, not per-record."""
    if total >= min_rows and failed / total > max_rate:
        raise RuntimeError(
            f"System-level inference failure: {failed}/{total} records failed "
            f"(> {max_rate:.0%}). Not publishing an all-failed Gold batch."
        )


def main() -> None:
    parser = argparse.ArgumentParser(description="Enrich Silver feedback with sentiment")
    parser.add_argument("--date", required=True, help="Silver ingest date (YYYY-MM-DD)")
    parser.add_argument("--silver-path", default=config.SILVER_CLEAN_PATH)
    parser.add_argument("--gold-path", default=config.GOLD_ROOT)
    parser.add_argument("--run-id", default=None)
    parser.add_argument("--partitions", type=int, default=0,
                        help="input partitions for inference (0 = 2 x default parallelism)")
    args = parser.parse_args()
    run_day = date.fromisoformat(args.date)
    run_date = run_day.isoformat()
    batch = config.batch_id_for(run_day)

    from common.runlog import JobRun, default_run_id
    from common.spark_session import get_spark

    spark = get_spark(f"gold-enrichment-{run_date}", {
        "spark.sql.execution.arrow.maxRecordsPerBatch": "500",
        "spark.python.worker.reuse": "true",
    })
    run_id = args.run_id or default_run_id("enrich", run_day)
    try:
        with JobRun(spark, run_id, "enrich", run_day) as run:
            output = str(Path(args.gold_path) / "feedback_enriched")
            failure_partition = Path(args.gold_path) / "inference_failures" / f"batch_id={batch}"
            silver = None
            if Path(args.silver_path).exists():
                silver = spark.read.parquet(args.silver_path).filter(
                    F.col("ingest_date") == F.lit(run_date).cast("date"))
            if silver is None or silver.limit(1).count() == 0:
                print(f"[INFO] No Silver rows for {run_date}; nothing to enrich.")
                for stale in (Path(output) / f"batch_id={batch}", failure_partition):
                    if stale.exists():
                        shutil.rmtree(stale)
                        print(f"[INFO] Removed stale {stale}")
                run.rows_in = run.rows_out = 0
                return
            batches = [row.batch_id for row in silver.select("batch_id").distinct().collect()]
            if batches != [batch]:
                raise ValueError(f"Unexpected Silver batch IDs for {run_date}: {batches}")
            expected = silver.count()

            parts = args.partitions or max(2, spark.sparkContext.defaultParallelism * 2)
            score = pandas_udf(score_batches, SCHEMA)
            enriched = (
                with_sentiment(silver.repartition(parts, "feedback_id")
                               .withColumn("scores", score("text_clean"))
                               .select("feedback_id", "scores.*", "batch_id"))
                .withColumn("model_name", F.lit(DEFAULT_MODEL))
                .withColumn("processed_at", F.current_timestamp())
                .withColumn("status", F.when(F.col("error").isNull(), "ok").otherwise("failed"))
                .select("feedback_id", "sentiment", "confidence", *PROBABILITIES,
                        "model_name", "processed_at", "status", "batch_id", "error")
            ).persist()

            counts = {r["status"]: r["count"] for r in enriched.groupBy("status").count().collect()}
            failed = counts.get("failed", 0)
            print(f"[INFO] Inference finished: {counts}")
            check_failure_rate(expected, failed, config.ENRICH_MAX_FAILURE_RATE)

            enriched.drop("error").coalesce(1).write.mode("overwrite").partitionBy("batch_id").parquet(output)
            written = spark.read.parquet(output).filter(F.col("batch_id") == batch)
            actual = written.count()
            unique = written.select("feedback_id").distinct().count()
            if actual != expected or unique != actual:
                raise RuntimeError(f"Row reconciliation failed: silver={expected}, gold={actual}, unique={unique}")
            failures = enriched.where(F.col("status") == "failed").select(
                "feedback_id", F.col("error").alias("error_message"),
                F.lit(1).alias("attempts"), F.col("processed_at").alias("last_attempt_at"),
            )
            # Replace this batch even when empty, so a successful rerun clears stale failures.
            failures.coalesce(1).write.mode("overwrite").parquet(str(failure_partition))
            written.groupBy("sentiment").count().orderBy("sentiment").show()
            enriched.unpersist()
            print(f"[INFO] Gold verified for {run_date}: silver={expected}, gold={actual}, unique={unique}")
            run.rows_in, run.rows_out = expected, actual
            elapsed = max(1e-9, time.time() - run._t0)
            run.details.update(ok=counts.get("ok", 0), failed=failed, model=DEFAULT_MODEL,
                               records_per_sec=round(expected / elapsed, 2))
    except Exception as exc:
        print(f"[ERROR] Gold enrichment failed: {exc}", file=sys.stderr)
        sys.exit(1)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
