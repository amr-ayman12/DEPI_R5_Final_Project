"""Manual Spark integration check. Run with spark-submit --master local[2]."""
import os
import subprocess
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession


def main():
    spark = SparkSession.builder.appName("check-enrich-failures").getOrCreate()
    job = Path(__file__).resolve().parents[1] / "jobs" / "enrich.py"
    run_date = date(2026, 11, 1)
    with TemporaryDirectory(prefix="enrich-failures-") as tmp:
        probe = str(Path(tmp) / "overwrite_probe")
        spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
        for pairs in ([(1, "b1"), (2, "b2")], [(3, "b2")]):
            (spark.createDataFrame(pairs, ["id", "batch_id"])
             .write.mode("overwrite").partitionBy("batch_id").parquet(probe))
        observed = [(row.id, row.batch_id) for row in spark.read.parquet(probe).orderBy("id").collect()]
        assert observed == [(1, "b1"), (3, "b2")], observed
        print(f"Dynamic overwrite: {observed}", flush=True)
        silver, gold = Path(tmp) / "silver", Path(tmp) / "gold"
        inputs = [("ok", "Great magazine!"), ("null", None),
                  ("spaces", "   "), ("forced", "FORCE_FAIL")]
        spark.createDataFrame(
            [(key, value, "b20261101", run_date) for key, value in inputs],
            "feedback_id string, text_clean string, batch_id string, ingest_date date",
        ).coalesce(1).write.parquet(str(silver))
        command = ["/opt/spark/bin/spark-submit", "--master", "local[2]", str(job),
                   "--date", str(run_date), "--silver-path", str(silver), "--gold-path", str(gold)]
        for run in range(1, 3):
            subprocess.run(command, check=True, env={**os.environ, "ENRICH_TEST_FORCE_FAIL": "1"})
            rows = spark.read.parquet(str(gold / "feedback_enriched")).collect()
            failures = spark.read.parquet(str(gold / "inference_failures")).collect()
            assert len(rows) == 4 and len(failures) == 3
            assert len({row.feedback_id for row in rows}) == 4
            assert sum(row.status == "ok" for row in rows) == 1
            assert sum(row.status == "failed" for row in rows) == 3
            assert {row.feedback_id for row in failures} == {"null", "spaces", "forced"}
            assert all(row.attempts == 1 and row.batch_id == "b20261101" for row in failures)
            for row in rows:
                if row.feedback_id == "ok":
                    assert row.status == "ok" and row.sentiment == "positive"
                else:
                    assert row.status == "failed"
                    assert all(row[field] is None for field in (
                        "sentiment", "confidence", "prob_neg", "prob_neu", "prob_pos",
                    ))
            print(f"Run {run}: gold=4, ok=1, failed=3, dead_letter=3, unique_gold=4, unique_dead_letter=3",
                  flush=True)
        retry_job = job.with_name("retry_failed.py")
        retry_command = [str(retry_job) if arg == str(job) else arg for arg in command]
        for run, expected_attempts in enumerate((2, 3, 3), 1):
            subprocess.run(retry_command, check=True, env={**os.environ, "ENRICH_TEST_FORCE_FAIL": "0"})
            rows = spark.read.parquet(str(gold / "feedback_enriched")).collect()
            failures = spark.read.parquet(str(gold / "inference_failures")).collect()
            assert len(rows) == 4 and len(failures) == 2
            assert all(row.batch_id == "b20261101" for row in [*rows, *failures])
            assert {row.feedback_id: row.status for row in rows} == {
                "ok": "ok", "forced": "ok", "null": "failed", "spaces": "failed",
            }
            assert {row.feedback_id: row.attempts for row in failures} == {
                "null": expected_attempts, "spaces": expected_attempts,
            }
            print(f"Retry run {run}: gold=4, ok=2, failed=2, attempts={expected_attempts}", flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
