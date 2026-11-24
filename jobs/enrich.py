"""Enrich Silver feedback with a Hugging Face sentiment model.

The model is loaded lazily once per Python worker.  Input and output are
Parquet datasets, matching jobs/clean.py rather than the aspirational SQL DDL.
"""

from __future__ import annotations

import argparse
import sys
from datetime import date
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import pandas_udf
from jobs.udf_test import PROBABILITIES, SCHEMA, score_batches

DEFAULT_MODEL = "cardiffnlp/twitter-roberta-base-sentiment-latest"


def with_sentiment(df):
    return (df.withColumn("confidence", F.greatest(*PROBABILITIES))
            .withColumn("sentiment",
                        F.when(F.col("error").isNotNull(), F.lit(None).cast("string"))
                        .when(F.col("confidence") == F.col("prob_neg"), "negative")
                        .when(F.col("confidence") == F.col("prob_neu"), "neutral")
                        .otherwise("positive")))


def main() -> None:
    parser = argparse.ArgumentParser(description="Enrich Silver feedback with sentiment")
    parser.add_argument("--date", required=True, help="Silver ingest date (YYYY-MM-DD)")
    parser.add_argument("--silver-path", default="/opt/project/data/silver/feedback_clean")
    parser.add_argument("--gold-path", default="/opt/project/data/gold")
    args = parser.parse_args()
    run_date = date.fromisoformat(args.date).isoformat()

    spark = (SparkSession.builder.appName(f"gold-enrichment-{run_date}")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.execution.arrow.maxRecordsPerBatch", "500")
             .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
             .config("spark.sql.execution.arrow.pyspark.enabled", "true")
             .config("spark.python.worker.reuse", "true").getOrCreate())
    try:
        silver = spark.read.parquet(args.silver_path).filter(
            F.col("ingest_date") == F.lit(run_date).cast("date")
        )
        if silver.limit(1).count() == 0:
            print(f"[INFO] No Silver rows for {run_date}; nothing to enrich.")
            return
        score = pandas_udf(score_batches, SCHEMA)
        enriched = (
            with_sentiment(silver.withColumn("scores", score("text_clean"))
                           .select("feedback_id", "scores.*", "batch_id"))
            .withColumn("model_name", F.lit(DEFAULT_MODEL))
            .withColumn("processed_at", F.current_timestamp())
            .withColumn("status", F.when(F.col("error").isNull(), "ok").otherwise("failed"))
            .select("feedback_id", "sentiment", "confidence", *PROBABILITIES,
                    "model_name", "processed_at", "status", "batch_id", "error")
        )
        batches = [row.batch_id for row in silver.select("batch_id").distinct().collect()]
        if batches != ["b" + run_date.replace("-", "")]:
            raise ValueError(f"Unexpected Silver batch IDs for {run_date}: {batches}")
        output = str(Path(args.gold_path) / "feedback_enriched")
        expected = silver.count()
        enriched = enriched.persist()
        enriched.drop("error").write.mode("overwrite").partitionBy("batch_id").parquet(output)
        written = spark.read.parquet(output).filter(F.col("batch_id") == batches[0])
        written.printSchema()
        actual = written.count()
        unique = written.select("feedback_id").distinct().count()
        if actual != expected or unique != actual:
            raise RuntimeError(f"Row reconciliation failed: silver={expected}, gold={actual}, unique={unique}")
        failures = enriched.where(F.col("status") == "failed").select(
            "feedback_id", F.col("error").alias("error_message"),
            F.lit(1).alias("attempts"), F.col("processed_at").alias("last_attempt_at"),
        )
        # Replace this batch even when empty, so a successful rerun clears stale failures.
        failure_partition = str(Path(args.gold_path) / "inference_failures" / f"batch_id={batches[0]}")
        failures.write.mode("overwrite").parquet(failure_partition)
        enriched.unpersist()
        print(f"[INFO] Gold verified for {run_date}: silver={expected}, gold={actual}, unique={unique}")
    except Exception as exc:
        print(f"[ERROR] Gold enrichment failed: {exc}", file=sys.stderr)
        sys.exit(1)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
