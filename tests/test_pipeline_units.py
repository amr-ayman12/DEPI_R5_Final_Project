"""Unit tests added during integration: shared schemas, PySpark CSV reader, cross-batch
dedupe, enrichment failure policy, data-quality checks, Spark SQL aggregations."""
import json
from datetime import date, datetime, timezone
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
UTC = timezone.utc


# ------------------------------------------------------------------ schemas
def test_schema_contract_columns_match_team_plan():
    from common import schemas as s

    names = lambda st: [f.name for f in st.fields]  # noqa: E731
    assert names(s.BRONZE_SCHEMA)[:3] == ["source", "source_record_id", "raw_payload"]
    for col in ("source", "source_record_id", "raw_payload", "ingested_at", "batch_id", "ingest_date"):
        assert col in names(s.BRONZE_SCHEMA)
    for col in ("feedback_id", "product_id", "category", "review_date", "rating", "text_clean", "text_hash", "batch_id"):
        assert col in names(s.SILVER_CLEAN_SCHEMA)
    for col in ("source_record_id", "reason", "batch_id"):
        assert col in names(s.SILVER_REJECTED_SCHEMA)
    for col in ("feedback_id", "sentiment", "confidence", "prob_neg", "prob_neu", "prob_pos",
                "model_name", "processed_at", "status"):
        assert col in names(s.GOLD_ENRICHED_SCHEMA)
    for col in ("feedback_id", "error_message", "attempts", "last_attempt_at"):
        assert col in names(s.GOLD_FAILURES_SCHEMA)
    for col in ("feedback_id", "product", "issue_type", "complaint", "requested_action"):
        assert col in names(s.LLM_EXTRACTION_SCHEMA)


def test_jobs_import_schemas_from_common():
    for job in ("ingest.py", "clean.py", "dq_checks.py"):
        assert "from common.schemas import" in (ROOT / "jobs" / job).read_text(encoding="utf-8")


# ------------------------------------------------------------------ CSV reader (PySpark) == csv module
def test_spark_csv_reader_matches_python_csv_reader(spark):
    import ingest

    csv_dir = ROOT / "sample" / "data" / "csv"
    start, end = ingest.EPOCH, datetime(2026, 11, 7, 23, 59, 59, tzinfo=UTC)
    spark_rows = ingest.read_csv_rows_spark(spark, str(csv_dir), start, end)
    py_rows = ingest.filter_csv_rows(ingest.read_csv_rows(csv_dir), start, end)
    assert len(spark_rows) == len(py_rows) == 2000
    by_id = {r["source_record_id"]: r for r in py_rows}
    for row in spark_rows:
        assert ingest.payload_from_csv_row(row) == ingest.payload_from_csv_row(by_id[row["source_record_id"]])


def test_spark_csv_reader_applies_watermark_window(spark):
    import ingest

    start = datetime(2026, 11, 1, 23, 59, 59, tzinfo=UTC)
    end = datetime(2026, 11, 2, 23, 59, 59, tzinfo=UTC)
    rows = ingest.read_csv_rows_spark(spark, str(ROOT / "sample" / "data" / "csv"), start, end)
    assert rows and all(r["source_updated_at"].startswith("2026-11-02") for r in rows)


def test_malformed_csv_row_is_kept_for_rejection():
    import ingest

    rows = ingest.csv_to_bronze_rows([{"source_record_id": "MS-9", "rating": "x", "verified_purchase": "True"}],
                                     date(2026, 11, 1), datetime(2026, 11, 1, tzinfo=UTC), "b20261101")
    assert rows[0][2] is None and json.loads(rows[0][3])["source_record_id"] == "MS-9"


# ------------------------------------------------------------------ cleaning: cross-batch duplicates
def test_cross_batch_duplicates_are_removed(spark):
    from jobs.clean import BRONZE_SCHEMA, SILVER_PRODUCTS_SCHEMA, transform_bronze_to_silver

    run_date = date(2026, 11, 2)
    ts = datetime(2026, 11, 2, tzinfo=UTC)
    payload = {"rating": 4.0, "title": "t", "text": "Same text", "images": [], "asin": "A", "parent_asin": "P1",
               "user_id": "U1", "timestamp": 1600000000000, "helpful_vote": 0, "verified_purchase": True}
    other = dict(payload, user_id="U2")   # same text, different customer -> independent review, kept
    bronze = spark.createDataFrame([
        ("csv", "MS-1", payload, None, ts, "b20261102", run_date),
        ("csv", "MS-2", other, None, ts, "b20261102", run_date),
    ], BRONZE_SCHEMA)
    products = spark.createDataFrame([("P1", "Mag", "Magazine Subscriptions", "Sub", None, None, None, None)],
                                     SILVER_PRODUCTS_SCHEMA)
    first, _, m1 = transform_bronze_to_silver(bronze, products, run_date)
    assert m1 == {"raw": 2, "clean": 2, "rejected": 0, "duplicates": 0}
    existing = first.filter("user_id = 'U1'").select("feedback_id")
    _, _, m2 = transform_bronze_to_silver(bronze, products, run_date, existing)
    assert m2 == {"raw": 2, "clean": 1, "rejected": 0, "duplicates": 1}


# ------------------------------------------------------------------ enrichment failure policy
def test_failure_rate_guard():
    from jobs.enrich import check_failure_rate

    check_failure_rate(100, 3, 0.5)            # a few bad records: fine
    check_failure_rate(5, 5, 0.5)              # tiny batch: per-record, not systemic
    with pytest.raises(RuntimeError, match="System-level"):
        check_failure_rate(100, 90, 0.5)


# ------------------------------------------------------------------ data quality
def _gold_rows(bad_sum=False):
    now = datetime(2026, 11, 2, 10, tzinfo=UTC)
    rows = [("f1", "positive", .8, .1, .1, .8, "m", now, "ok"),
            ("f2", "negative", .7, .7, .2, .1, "m", now, "ok"),
            ("f3", None, None, None, None, None, "m", now, "failed")]
    if bad_sum:
        rows[0] = ("f1", "positive", .8, .5, .1, .8, "m", now, "ok")
    return rows


def _write_layers(spark, tmp, bad_sum=False):
    from pyspark.sql import functions as F

    silver = tmp / "silver"
    gold = tmp / "gold"
    spark.createDataFrame([("f1",), ("f2",), ("f3",)], "feedback_id string").withColumn(
        "ingest_date", F.lit("2026-11-02").cast("date")).write.partitionBy("ingest_date").parquet(str(silver / "feedback_clean"))
    cols = "feedback_id string, sentiment string, confidence double, prob_neg double, prob_neu double, prob_pos double, model_name string, processed_at timestamp, status string"
    spark.createDataFrame(_gold_rows(bad_sum), cols).withColumn("batch_id", F.lit("b20261102")) \
        .write.partitionBy("batch_id").parquet(str(gold / "feedback_enriched"))
    spark.createDataFrame([("f3", "empty_text", 1, datetime(2026, 11, 2, tzinfo=UTC))],
                          "feedback_id string, error_message string, attempts int, last_attempt_at timestamp") \
        .write.parquet(str(gold / "inference_failures" / "batch_id=b20261102"))
    return str(silver), str(gold)


def test_gold_dq_passes_on_valid_batch(spark, tmp_path):
    from jobs.dq_checks import gold_checks

    silver, gold = _write_layers(spark, tmp_path)
    checks = gold_checks(spark, date(2026, 11, 2), silver, gold)
    failed = [c.name for c in checks if not c.passed and c.severity == "critical"]
    assert failed == []


def test_gold_dq_detects_probabilities_not_summing_to_one(spark, tmp_path):
    from jobs.dq_checks import gold_checks

    silver, gold = _write_layers(spark, tmp_path, bad_sum=True)
    checks = {c.name: c for c in gold_checks(spark, date(2026, 11, 2), silver, gold)}
    assert not checks["probabilities_sum_to_1"].passed and checks["probabilities_sum_to_1"].failed_records == 1
    assert checks["confidence_equals_max_probability"].passed   # only the sum is wrong in this fixture


def test_bronze_dq_detects_duplicates_and_bad_source(spark, tmp_path):
    from common.schemas import BRONZE_SCHEMA
    from jobs.dq_checks import bronze_checks

    ts, d = datetime(2026, 11, 2, tzinfo=UTC), date(2026, 11, 2)
    rows = [("csv", "MS-1", "{}", None, ts, "b20261102", d), ("csv", "MS-1", "{}", None, ts, "b20261102", d),
            ("ftp", "MS-2", "{}", None, ts, "b20261102", d)]
    path = str(tmp_path / "bronze")
    spark.createDataFrame(rows, BRONZE_SCHEMA).write.partitionBy("ingest_date").parquet(path)
    checks = {c.name: c for c in bronze_checks(spark, d, path, {"csv": 2, "api": 0, "jdbc": 0})}
    assert not checks["unique_source_record"].passed
    assert not checks["valid_source_names"].passed
    assert not checks["per_source_reconciliation_with_watermark"].passed   # ftp row not in watermark
    assert checks["schema_matches_contract"].passed


# ------------------------------------------------------------------ Spark SQL aggregations
def test_marts_use_correct_denominators(spark, tmp_path):
    from pyspark.sql import functions as F

    from jobs import aggregate

    silver, gold = tmp_path / "silver", tmp_path / "gold"
    d = date(2026, 11, 2)
    clean_rows = []
    labels = ["negative", "negative", "positive", "neutral", "positive"]
    for i, lab in enumerate(labels):
        prod = "P1" if i < 3 else "P2"
        clean_rows.append((f"f{i}", "csv", f"MS-{i}", prod, "Magazine Subscriptions", "U", date(2020, 1, 1 + i),
                           5 - i, "t", "text", "h" * 64, True, 0, "b20261102", d))
    from common.schemas import SILVER_CLEAN_SCHEMA, SILVER_PRODUCTS_SCHEMA
    spark.createDataFrame(clean_rows, SILVER_CLEAN_SCHEMA).write.partitionBy("ingest_date").parquet(str(silver / "feedback_clean"))
    spark.createDataFrame([("P1", "Mag One", "Magazine Subscriptions", "Cooking", "Pub", 4.0, 10, 9.99),
                           ("P2", "Mag Two", "Magazine Subscriptions", "Travel", None, 3.0, 5, None)],
                          SILVER_PRODUCTS_SCHEMA).write.parquet(str(silver / "products"))
    now = datetime(2026, 11, 2, 10, tzinfo=UTC)
    probs = {"negative": (.8, .1, .1), "neutral": (.1, .8, .1), "positive": (.1, .1, .8)}
    gold_rows = [(f"f{i}", lab, .8, *probs[lab], "m", now, "ok") for i, lab in enumerate(labels)]
    gold_rows.append(("fX", None, None, None, None, None, "m", now, "failed"))
    spark.createDataFrame(gold_rows, "feedback_id string, sentiment string, confidence double, prob_neg double, prob_neu double, prob_pos double, model_name string, processed_at timestamp, status string") \
        .withColumn("batch_id", F.lit("b20261102")).write.partitionBy("batch_id").parquet(str(gold / "feedback_enriched"))

    aggregate.register_views(spark, str(silver), str(gold))
    marts = aggregate.build_marts(spark)
    kpi = marts["kpi_overview"].first()
    assert kpi["total_reviews"] == 5 and kpi["failed_inference"] == 1
    assert kpi["negative_pct"] == pytest.approx(0.4)
    p1 = marts["product_kpis"].filter("product_id = 'P1'").first()
    assert p1["negative_rate"] == pytest.approx(2 / 3)      # denominator: P1's scored reviews
    cat = {r["category"]: r for r in marts["category_kpis"].collect()}
    assert set(cat) == {"Cooking", "Travel"} and cat["Travel"]["negative_rate"] == 0
    proc = marts["summary_processing"].first()
    assert (proc["silver_records"], proc["scored_ok"], proc["scored_failed"]) == (5, 5, 1)
    assert sum(r["reviews"] for r in marts["summary_sentiment"].collect()) == 5

    dim_category, dim_product, dim_date = aggregate.build_dimensions(spark)
    assert {r["category_id"] for r in dim_category.collect()} == {"cooking", "travel"}
    assert dim_date.count() == 5 and dim_product.count() == 2
    jan1 = dim_date.filter("date_key = 20200101").first()
    assert (jan1["day_of_week"], jan1["day_name"], jan1["quarter"]) == (3, "Wednesday", 1)
    fact = aggregate.build_fact_stage(spark, "b20261102")
    assert fact.count() == 5 and fact.filter("category_id = 'cooking'").count() == 3


# ------------------------------------------------------------------ optional LLM extension
def test_llm_sanitizer_drops_invented_product():
    pytest.importorskip("pydantic")
    from jobs.llm_extract import Extraction, sanitize

    r = sanitize(Extraction(product="Time Magazine", issue_type="delivery", complaint="  ", requested_action="refund"),
                 "My issues never arrived.", "Late", "Taste of Home")
    assert r.product is None and r.complaint is None and r.issue_type == "delivery"
    r = sanitize(Extraction(product="Taste of Home"), "taste of home stopped coming", "", "")
    assert r.product == "Taste of Home"
