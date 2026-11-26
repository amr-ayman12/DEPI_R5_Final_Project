"""Data-quality checks (Person 5) after Bronze, Silver, Gold and the warehouse load.

PySpark-native checks. Every result is written to dq.check_results (upsert on
run_id/stage/check_name, so a rerun replaces its own rows) BEFORE the job decides its
exit code. A failed check with severity 'critical' fails the job (and the Airflow task);
a failed 'warning' is only recorded.

Run: spark-submit jobs/dq_checks.py --stage bronze|silver|gold|warehouse --date YYYY-MM-DD
"""
from __future__ import annotations

import argparse
import json
import sys
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from pyspark.sql import DataFrame, SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from common import config, db  # noqa: E402
from common.schemas import (  # noqa: E402
    BRONZE_SCHEMA,
    INFERENCE_STATUSES,
    REJECTION_REASONS,
    SENTIMENT_LABELS,
    SILVER_CLEAN_SCHEMA,
    VALID_SOURCES,
    same_columns,
)

PROB_SUM_TOLERANCE = 1e-4
MIN_REVIEW_DATE = "1995-01-01"


@dataclass
class Check:
    name: str
    passed: bool
    severity: str = "critical"          # critical -> fails the task, warning -> recorded only
    failed_records: int = 0
    details: dict = field(default_factory=dict)


def check_zero(name: str, bad_rows: int, severity: str = "critical", **details) -> Check:
    return Check(name, bad_rows == 0, severity, int(bad_rows), details)


def _partition(df: DataFrame, col: str, value) -> DataFrame:
    return df.filter(F.col(col) == F.lit(value))


# ---------------------------------------------------------------------------------- bronze
def bronze_checks(spark: SparkSession, run_date: date, bronze_path: str, watermark_counts: dict | None) -> list[Check]:
    batch = config.batch_id_for(run_date)
    part = Path(bronze_path) / f"ingest_date={run_date.isoformat()}"
    if not part.exists():
        return [Check("row_count", True, "warning", 0, {"rows": 0, "note": "no new source rows for this date"})]
    df = _partition(spark.read.parquet(bronze_path), "ingest_date", run_date).cache()
    total = df.count()
    agg = df.agg(
        F.sum(F.when(~F.col("source").isin(*VALID_SOURCES), 1).otherwise(0)).alias("bad_source"),
        F.sum(F.when(F.col("source_record_id").isNull() | (F.trim("source_record_id") == ""), 1).otherwise(0)).alias("missing_id"),
        F.sum(F.when(F.col("ingested_at").isNull() | F.col("batch_id").isNull(), 1).otherwise(0)).alias("missing_meta"),
        F.sum(F.when(F.col("raw_payload").isNull() & F.col("raw_text").isNull(), 1).otherwise(0)).alias("no_payload"),
        F.sum(F.when(F.col("raw_payload").isNull(), 1).otherwise(0)).alias("unparsed_payload"),
        F.sum(F.when(F.col("batch_id") != batch, 1).otherwise(0)).alias("wrong_batch"),
        F.countDistinct("source", "source_record_id").alias("distinct_keys"),
    ).first()
    per_source = {r["source"]: r["count"] for r in df.groupBy("source").count().collect()}
    checks = [
        Check("schema_matches_contract", same_columns(df.schema, BRONZE_SCHEMA), details={"columns": df.columns}),
        Check("row_count", total > 0, "warning", 0 if total else 1, {"rows": total, "per_source": per_source}),
        check_zero("valid_source_names", agg["bad_source"], allowed=list(VALID_SOURCES)),
        check_zero("source_record_id_not_null", agg["missing_id"]),
        check_zero("required_metadata_not_null", agg["missing_meta"]),
        check_zero("payload_present", agg["no_payload"]),
        Check("unparsed_payload_share", agg["unparsed_payload"] <= max(1, 0.01 * total), "warning",
              agg["unparsed_payload"], {"threshold": "1% of rows (min 1)", "rows": total}),
        check_zero("batch_id_matches_run_date", agg["wrong_batch"], expected=batch),
        check_zero("unique_source_record", total - agg["distinct_keys"], rows=total),
    ]
    if watermark_counts is not None:
        mismatch = {s: {"bronze": per_source.get(s, 0), "watermark": watermark_counts.get(s, 0)}
                    for s in sorted(set(VALID_SOURCES) | set(per_source) | set(watermark_counts))
                    if per_source.get(s, 0) != watermark_counts.get(s, 0)}
        checks.append(Check("per_source_reconciliation_with_watermark", not mismatch,
                            failed_records=len(mismatch),
                            details={"per_source": per_source, "watermark": watermark_counts, "mismatch": mismatch}))
    df.unpersist()
    return checks


def watermark_counts_for(spark, run_date: date) -> dict | None:
    try:
        with db.connection(spark) as conn:
            rows = db.query(conn, "SELECT source, rows_read FROM ingest.watermark "
                                  "WHERE run_date = CAST(? AS date) AND status = 'success'", (run_date.isoformat(),))
        return {s: int(n) for s, n in rows} if rows else None
    except Exception as exc:
        print(f"[WARN] cannot read ingest.watermark: {exc}")
        return None


# ---------------------------------------------------------------------------------- silver
def silver_checks(spark: SparkSession, run_date: date, bronze_path: str, silver_root: str) -> list[Check]:
    d = run_date.isoformat()
    clean_path, rej_path = str(Path(silver_root) / "feedback_clean"), str(Path(silver_root) / "feedback_rejected")
    bronze_part = Path(bronze_path) / f"ingest_date={d}"
    bronze_n = _partition(spark.read.parquet(bronze_path), "ingest_date", run_date).count() if bronze_part.exists() else 0
    clean_exists = (Path(clean_path) / f"ingest_date={d}").exists()
    rej_exists = (Path(rej_path) / f"ingest_date={d}").exists()
    if bronze_n == 0:
        return [Check("row_count", True, "warning", 0, {"rows": 0, "note": "no bronze rows for this date"})]

    clean_all = spark.read.parquet(clean_path) if Path(clean_path).exists() else None
    clean = _partition(clean_all, "ingest_date", run_date).cache() if clean_exists else None
    rejected = _partition(spark.read.parquet(rej_path), "ingest_date", run_date) if rej_exists else None
    n_clean = clean.count() if clean is not None else 0
    n_rej = rejected.count() if rejected is not None else 0
    duplicates = bronze_n - n_clean - n_rej
    checks = [
        Check("reconciliation_bronze_eq_clean_plus_rejected_plus_duplicates", duplicates >= 0,
              failed_records=max(0, -duplicates),
              details={"bronze": bronze_n, "clean": n_clean, "rejected": n_rej, "duplicates_removed": duplicates}),
        Check("rejection_rate", n_rej <= 0.10 * bronze_n, "warning", n_rej,
              {"rate": round(n_rej / bronze_n, 4), "threshold": 0.10}),
    ]
    if rejected is not None:
        bad_reason = rejected.filter(~F.col("reason").isin(*REJECTION_REASONS)).count()
        reasons = {r["reason"]: r["count"] for r in rejected.groupBy("reason").count().collect()}
        checks.append(check_zero("rejection_reasons_valid", bad_reason, reasons=reasons))
    if clean is None:
        checks.append(Check("clean_rows_present", False, "warning", 1, {"clean": 0}))
        return checks

    products_path = Path(silver_root) / "products"
    products = spark.read.parquet(str(products_path)).select("product_id") if products_path.exists() else None
    agg = clean.agg(
        F.sum(F.when(F.col("rating").isNull() | ~F.col("rating").between(1, 5), 1).otherwise(0)).alias("bad_rating"),
        F.sum(F.when(F.col("text_clean").isNull() | (F.length(F.trim("text_clean")) == 0), 1).otherwise(0)).alias("empty_text"),
        F.sum(F.when(F.col("product_id").isNull() | (F.trim("product_id") == ""), 1).otherwise(0)).alias("bad_product"),
        F.sum(F.when(F.col("category").isNull() | (F.trim("category") == ""), 1).otherwise(0)).alias("bad_category"),
        F.sum(F.when(F.col("review_date").isNull() | (F.col("review_date") < F.lit(MIN_REVIEW_DATE).cast("date"))
                     | (F.col("review_date") > F.lit(d).cast("date")), 1).otherwise(0)).alias("bad_date"),
        F.sum(F.when(F.length("text_hash") != 64, 1).otherwise(0)).alias("bad_hash"),
        F.sum(F.when(F.col("text_hash") != F.sha2(F.lower("text_clean"), 256), 1).otherwise(0)).alias("hash_mismatch"),
        F.countDistinct("feedback_id").alias("distinct_ids"),
    ).first()
    global_total = clean_all.count()
    global_distinct = clean_all.select("feedback_id").distinct().count()
    checks += [
        Check("schema_matches_contract", same_columns(clean.schema, SILVER_CLEAN_SCHEMA), details={"columns": clean.columns}),
        check_zero("unique_feedback_id_in_batch", n_clean - agg["distinct_ids"], rows=n_clean),
        check_zero("unique_feedback_id_all_batches", global_total - global_distinct, rows=global_total),
        check_zero("rating_between_1_and_5", agg["bad_rating"]),
        check_zero("text_not_empty", agg["empty_text"]),
        check_zero("product_id_not_null", agg["bad_product"]),
        check_zero("category_not_null", agg["bad_category"]),
        check_zero("review_date_valid", agg["bad_date"], min=MIN_REVIEW_DATE, max=d),
        check_zero("text_hash_is_sha256_of_text", agg["bad_hash"] + agg["hash_mismatch"]),
    ]
    if products is not None:
        orphans = clean.join(products, "product_id", "left_anti").count()
        checks.append(check_zero("product_id_exists_in_catalog", orphans))
    clean.unpersist()
    return checks


# ---------------------------------------------------------------------------------- gold
def gold_checks(spark: SparkSession, run_date: date, silver_root: str, gold_root: str) -> list[Check]:
    d, batch = run_date.isoformat(), config.batch_id_for(run_date)
    clean_part = Path(silver_root) / "feedback_clean" / f"ingest_date={d}"
    gold_part = Path(gold_root) / "feedback_enriched" / f"batch_id={batch}"
    fail_part = Path(gold_root) / "inference_failures" / f"batch_id={batch}"
    if not clean_part.exists():
        return [Check("row_count", True, "warning", 0, {"rows": 0, "note": "no silver rows for this date"})]
    if not gold_part.exists():
        return [Check("gold_partition_exists", False, details={"expected": str(gold_part)})]
    silver_ids = spark.read.parquet(str(clean_part)).select("feedback_id")
    gold = spark.read.parquet(str(gold_part)).cache()
    total = gold.count()
    probs = [F.col(c) for c in ("prob_neg", "prob_neu", "prob_pos")]
    ok = F.col("status") == "ok"
    max_prob = F.greatest(*probs)
    argmax = (F.when(F.col("prob_neg") == max_prob, "negative")
              .when(F.col("prob_neu") == max_prob, "neutral").otherwise("positive"))
    agg = gold.agg(
        F.sum(F.when(~F.col("status").isin(*INFERENCE_STATUSES) | F.col("status").isNull(), 1).otherwise(0)).alias("bad_status"),
        F.sum(F.when(ok & (~F.col("sentiment").isin(*SENTIMENT_LABELS) | F.col("sentiment").isNull()), 1).otherwise(0)).alias("bad_sentiment"),
        F.sum(F.when(F.col("model_name").isNull() | (F.trim("model_name") == ""), 1).otherwise(0)).alias("bad_model"),
        F.sum(F.when(F.col("processed_at").isNull() | (F.col("processed_at") > F.current_timestamp()), 1).otherwise(0)).alias("bad_ts"),
        F.sum(F.when(ok & (probs[0].isNull() | probs[1].isNull() | probs[2].isNull() | F.col("confidence").isNull()), 1).otherwise(0)).alias("null_probs"),
        F.sum(F.when(ok & ((probs[0] < 0) | (probs[0] > 1) | (probs[1] < 0) | (probs[1] > 1) | (probs[2] < 0) | (probs[2] > 1)), 1).otherwise(0)).alias("prob_range"),
        F.sum(F.when(ok & (F.abs(probs[0] + probs[1] + probs[2] - 1) > PROB_SUM_TOLERANCE), 1).otherwise(0)).alias("prob_sum"),
        F.sum(F.when(ok & (F.abs(F.col("confidence") - max_prob) > 1e-9), 1).otherwise(0)).alias("conf_mismatch"),
        F.sum(F.when(ok & (F.col("sentiment") != argmax), 1).otherwise(0)).alias("label_mismatch"),
        F.sum(F.when(~ok & (F.col("sentiment").isNotNull() | F.col("confidence").isNotNull()), 1).otherwise(0)).alias("failed_with_scores"),
        F.sum(F.when(~ok, 1).otherwise(0)).alias("failed"),
        F.countDistinct("feedback_id").alias("distinct_ids"),
    ).first()
    missing_in_gold = silver_ids.join(gold.select("feedback_id"), "feedback_id", "left_anti").count()
    not_in_silver = gold.select("feedback_id").join(silver_ids, "feedback_id", "left_anti").count()
    failed_ids = gold.filter(~ok).select("feedback_id")
    logged = spark.read.parquet(str(fail_part)).select("feedback_id") if fail_part.exists() else failed_ids.limit(0)
    dl_mismatch = failed_ids.exceptAll(logged).count() + logged.exceptAll(failed_ids).count()
    sentiments = {r["sentiment"]: r["count"] for r in gold.filter(ok).groupBy("sentiment").count().collect()}
    checks = [
        check_zero("unique_feedback_id", total - agg["distinct_ids"], rows=total),
        check_zero("every_silver_record_in_gold", missing_in_gold),
        check_zero("referential_integrity_gold_to_silver", not_in_silver),
        check_zero("valid_status_values", agg["bad_status"], allowed=list(INFERENCE_STATUSES)),
        check_zero("valid_sentiment_values", agg["bad_sentiment"], allowed=list(SENTIMENT_LABELS), distribution=sentiments),
        check_zero("model_name_present", agg["bad_model"]),
        check_zero("processed_at_valid", agg["bad_ts"]),
        check_zero("probabilities_not_null_for_ok", agg["null_probs"]),
        check_zero("probabilities_between_0_and_1", agg["prob_range"]),
        check_zero("probabilities_sum_to_1", agg["prob_sum"], tolerance=PROB_SUM_TOLERANCE),
        check_zero("confidence_equals_max_probability", agg["conf_mismatch"]),
        check_zero("sentiment_equals_argmax", agg["label_mismatch"]),
        check_zero("failed_rows_have_no_scores", agg["failed_with_scores"]),
        check_zero("dead_letter_matches_failed_rows", dl_mismatch, failed=agg["failed"]),
        Check("inference_failure_rate", agg["failed"] <= 0.05 * total, "warning", agg["failed"],
              {"rate": round(agg["failed"] / total, 4) if total else 0, "threshold": 0.05, "rows": total}),
    ]
    gold.unpersist()
    return checks


# ---------------------------------------------------------------------------------- warehouse
def warehouse_checks(spark: SparkSession, gold_root: str) -> list[Check]:
    gold = spark.read.parquet(str(Path(gold_root) / "feedback_enriched"))
    gold_ok = gold.filter(F.col("status") == "ok").select("feedback_id").distinct().count()
    with db.connection(spark) as conn:
        def one(sql):
            return int(db.query(conn, sql)[0][0])
        fact = one("SELECT count(*) FROM dw.fact_customer_feedback")
        orphans = one("""SELECT count(*) FROM dw.fact_customer_feedback f
                         LEFT JOIN dw.dim_product p ON p.product_key = f.product_key
                         LEFT JOIN dw.dim_date d ON d.date_key = f.date_key
                         LEFT JOIN dw.dim_category c ON c.category_key = f.category_key
                         LEFT JOIN dw.dim_sentiment s ON s.sentiment_key = f.sentiment_key
                         WHERE p.product_key IS NULL OR d.date_key IS NULL OR c.category_key IS NULL OR s.sentiment_key IS NULL""")
        mart_sent = one("SELECT coalesce(sum(reviews), 0) FROM mart.summary_sentiment")
        mart_cat = one("SELECT coalesce(sum(reviews), 0) FROM mart.summary_category")
        mart_prod = one("SELECT coalesce(sum(reviews), 0) FROM mart.summary_product")
        kpi = one("SELECT coalesce(max(total_reviews), 0) FROM mart.kpi_overview")
        dims = {t: one(f"SELECT count(*) FROM dw.{t}") for t in ("dim_product", "dim_date", "dim_category", "dim_sentiment")}
    return [
        check_zero("fact_rows_equal_gold_ok_records", abs(fact - gold_ok), fact=fact, gold_ok=gold_ok),
        check_zero("fact_foreign_keys_resolve", orphans),
        check_zero("mart_sentiment_total_equals_fact", abs(mart_sent - fact), mart=mart_sent, fact=fact),
        check_zero("mart_category_total_equals_fact", abs(mart_cat - fact), mart=mart_cat, fact=fact),
        check_zero("mart_product_total_equals_fact", abs(mart_prod - fact), mart=mart_prod, fact=fact),
        check_zero("kpi_overview_total_equals_fact", abs(kpi - fact), kpi=kpi, fact=fact),
        Check("dimensions_populated", all(v > 0 for v in dims.values()), failed_records=sum(1 for v in dims.values() if v == 0), details=dims),
    ]


# ---------------------------------------------------------------------------------- persist
def persist_results(spark, run_id: str, stage: str, run_date: date, checks: list[Check]) -> None:
    now = datetime.now(timezone.utc).isoformat()
    rows = [(run_id, stage, c.name, bool(c.passed),
             json.dumps({**c.details, "severity": c.severity, "failed_records": c.failed_records}, default=str),
             now, c.severity, run_date.isoformat(), int(c.failed_records)) for c in checks]
    with db.connection(spark, autocommit=False) as conn:
        db.execute_many(conn, """
            INSERT INTO dq.check_results (run_id, stage, check_name, passed, details, checked_at, severity, run_date, failed_records)
            VALUES (?, ?, ?, ?, CAST(? AS jsonb), CAST(? AS timestamptz), ?, CAST(? AS date), ?)
            ON CONFLICT (run_id, stage, check_name) DO UPDATE SET passed = EXCLUDED.passed,
              details = EXCLUDED.details, checked_at = EXCLUDED.checked_at, severity = EXCLUDED.severity,
              run_date = EXCLUDED.run_date, failed_records = EXCLUDED.failed_records""", rows)


def report(stage: str, checks: list[Check]) -> bool:
    critical_failed = [c for c in checks if not c.passed and c.severity == "critical"]
    for c in checks:
        flag = "PASS" if c.passed else ("FAIL" if c.severity == "critical" else "WARN")
        print(f"[DQ {stage}] {flag:4} {c.name:55} failed_records={c.failed_records} {json.dumps(c.details, default=str)[:300]}")
    print(f"[DQ {stage}] {len(checks)} checks, {sum(c.passed for c in checks)} passed, "
          f"{len(critical_failed)} critical failures")
    return not critical_failed


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--stage", required=True, choices=["bronze", "silver", "gold", "warehouse"])
    parser.add_argument("--date", required=True)
    parser.add_argument("--run-id", default=None)
    parser.add_argument("--bronze-path", default=config.BRONZE_PATH)
    parser.add_argument("--silver-root", default=config.SILVER_ROOT)
    parser.add_argument("--gold-root", default=config.GOLD_ROOT)
    args = parser.parse_args()
    run_date = date.fromisoformat(args.date)

    from common.runlog import default_run_id
    from common.spark_session import get_spark

    run_id = args.run_id or default_run_id("dq", run_date)
    spark = get_spark(f"dq-{args.stage}-{run_date}")
    try:
        if args.stage == "bronze":
            checks = bronze_checks(spark, run_date, args.bronze_path, watermark_counts_for(spark, run_date))
        elif args.stage == "silver":
            checks = silver_checks(spark, run_date, args.bronze_path, args.silver_root)
        elif args.stage == "gold":
            checks = gold_checks(spark, run_date, args.silver_root, args.gold_root)
        else:
            checks = warehouse_checks(spark, args.gold_root)
        persist_results(spark, run_id, args.stage, run_date, checks)   # persist first ...
        ok = report(args.stage, checks)                                # ... then decide
    finally:
        spark.stop()
    if not ok:
        print(f"[DQ {args.stage}] critical data-quality failure -> exit 1", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
