"""Retry job (Person 4): re-score the dead-letter records of one Gold batch.

Reads gold/inference_failures for the batch, re-runs the model on the ORIGINAL Silver
text for records with attempts < MAX_INFERENCE_ATTEMPTS (default 3), moves recovered
records into gold/feedback_enriched (status='ok') and keeps the rest with attempts + 1.
Both partitions are staged, validated and then swapped in, so a rerun cannot duplicate.

Run: spark-submit jobs/retry_failed.py --date YYYY-MM-DD
"""
import argparse
import sys
from datetime import date
from pathlib import Path
from shutil import rmtree
from tempfile import mkdtemp

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))  # project root

from pyspark.sql import SparkSession, functions as F  # noqa: E402

from common import config  # noqa: E402
from jobs.enrich import DEFAULT_MODEL, with_sentiment  # noqa: E402
from jobs.udf_test import SCHEMA, score_batches  # noqa: E402


def retryable(failures, max_attempts=config.MAX_INFERENCE_ATTEMPTS):
    return failures.where(F.col("attempts") < max_attempts)


def publish(pairs, staging):
    """Restore the original partitions if a rename raises."""
    backups, installed = [], []
    try:
        for original, replacement in pairs:
            backup = staging / (replacement.name + "-backup")
            original.rename(backup)
            backups.append((original, backup))
            replacement.rename(original)
            installed.append((original, replacement))
    except BaseException:
        for original, replacement in reversed(installed):
            original.rename(replacement)
        for original, backup in reversed(backups):
            backup.rename(original)
        raise


def retry(spark, run_date, silver_path, gold):
    batch = "b" + run_date.strftime("%Y%m%d")
    enriched_path = gold / "feedback_enriched" / f"batch_id={batch}"
    failure_path = gold / "inference_failures" / f"batch_id={batch}"
    if not failure_path.exists():
        print("No failure partition.")
        return {"attempted": 0, "recovered": 0, "still_failed": 0}
    # The partition directory supplies batch_id when readers open the table root.
    enriched = spark.read.parquet(str(enriched_path)).drop("batch_id")
    failures = spark.read.parquet(str(failure_path)).drop("batch_id")
    pending = retryable(failures)
    if not pending.take(1):
        print("No retryable failures.")
        return {"attempted": 0, "recovered": 0, "still_failed": failures.count()}
    silver = (spark.read.parquet(silver_path)
              .where((F.col("ingest_date") == F.lit(run_date)) & (F.col("batch_id") == batch))
              .select("feedback_id", "text_clean"))
    score = F.pandas_udf(score_batches, SCHEMA)
    checks = (pending.join(silver.withColumn("_found", F.lit(True)), "feedback_id", "left")
              .withColumn("scores", score("text_clean"))
              .select("feedback_id", "attempts", "_found", "scores.*")
              .withColumn("error", F.when(F.col("_found").isNull(), "missing_silver")
                          .otherwise(F.col("error")))
              .withColumn("now", F.current_timestamp()).persist())
    try:
        attempted = checks.count()
        recovered = (with_sentiment(checks.where(F.col("error").isNull()))
                     .withColumn("status", F.lit("ok"))
                     .withColumn("model_name", F.lit(DEFAULT_MODEL))
                     .withColumn("processed_at", F.col("now")).select(*enriched.columns))
        recovered_count = recovered.count()
        next_gold = enriched.join(recovered.select("feedback_id"), "feedback_id", "left_anti").unionByName(recovered)
        next_failures = failures.join(checks.select("feedback_id"), "feedback_id", "left_anti").unionByName(
            checks.where(F.col("error").isNotNull()).select(
                "feedback_id", F.col("error").alias("error_message"),
                (F.col("attempts") + 1).alias("attempts"), F.col("now").alias("last_attempt_at"),
            )
        )
        staging = Path(mkdtemp(prefix=f".retry-{batch}-", dir=gold))
        gold_tmp, failures_tmp = staging / "enriched", staging / "failures"
        next_gold.write.parquet(str(gold_tmp))
        next_failures.write.parquet(str(failures_tmp))
        staged_gold = spark.read.parquet(str(gold_tmp))
        staged_failures = spark.read.parquet(str(failures_tmp))
        failed_ids = staged_gold.where(F.col("status") == "failed").select("feedback_id")
        logged_ids = staged_failures.select("feedback_id")
        if (staged_gold.count() != enriched.count()
                or staged_gold.count() != staged_gold.select("feedback_id").distinct().count()
                or failed_ids.exceptAll(logged_ids).take(1)
                or logged_ids.exceptAll(failed_ids).take(1)):
            raise RuntimeError(f"Invalid staged partitions at {staging}")
        still_failed = staged_failures.count()
        publish([(enriched_path, gold_tmp), (failure_path, failures_tmp)], staging)
        rmtree(staging)
        print(f"Retry verified: attempted={attempted}, recovered={recovered_count}, still_failed={attempted - recovered_count}")
        return {"attempted": attempted, "recovered": recovered_count, "still_failed": still_failed}
    finally:
        checks.unpersist()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True, type=date.fromisoformat)
    parser.add_argument("--silver-path", default=config.SILVER_CLEAN_PATH)
    parser.add_argument("--gold-path", type=Path, default=Path(config.GOLD_ROOT))
    parser.add_argument("--run-id", default=None)
    args = parser.parse_args()

    from common.runlog import JobRun, default_run_id
    from common.spark_session import get_spark

    spark = get_spark("retry-sentiment", {
        "spark.sql.execution.arrow.maxRecordsPerBatch": "500",
        "spark.python.worker.reuse": "true",
    })
    try:
        with JobRun(spark, args.run_id or default_run_id("retry", args.date), "retry_failed", args.date) as run:
            stats = retry(spark, args.date, args.silver_path, args.gold_path)
            run.rows_in, run.rows_out = stats["attempted"], stats["recovered"]
            run.details.update(stats)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()