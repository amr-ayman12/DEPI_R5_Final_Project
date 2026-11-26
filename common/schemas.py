"""The schema contract between pipeline stages (one place, imported by every job).

Columns follow the team plan (خطة المشروع, "الجداول Schemas"). Extra operational columns
that the existing jobs already wrote (source, source_record_id, user_id, ingest_date, ...)
are kept for lineage and partitioning; no planned column was renamed.
"""
from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DateType,
    DoubleType,
    IntegerType,
    LongType,
    MapType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

VALID_SOURCES = ("csv", "api", "jdbc")
SENTIMENT_LABELS = ("negative", "neutral", "positive")
PROBABILITY_COLUMNS = ("prob_neg", "prob_neu", "prob_pos")
INFERENCE_STATUSES = ("ok", "failed")
REJECTION_REASONS = (
    "malformed_record", "missing_id", "missing_product", "unknown_product",
    "empty_text", "bad_date", "future_date", "bad_rating",
)

# The 10 original fields of an Amazon review (raw_payload content), original names & types.
PAYLOAD_SCHEMA = StructType([
    StructField("rating", DoubleType(), True),
    StructField("title", StringType(), True),
    StructField("text", StringType(), True),
    StructField("images", ArrayType(MapType(StringType(), StringType())), True),
    StructField("asin", StringType(), True),
    StructField("parent_asin", StringType(), True),
    StructField("user_id", StringType(), True),
    StructField("timestamp", LongType(), True),
    StructField("helpful_vote", IntegerType(), True),
    StructField("verified_purchase", BooleanType(), True),
])

# ------------------------------------------------------------------ bronze.feedback_raw
BRONZE_SCHEMA = StructType([
    StructField("source", StringType(), False),
    StructField("source_record_id", StringType(), False),
    StructField("raw_payload", StringType(), True),   # JSON text of the original review
    StructField("raw_text", StringType(), True),      # only for lines that are not valid JSON
    StructField("ingested_at", TimestampType(), False),
    StructField("batch_id", StringType(), False),
    StructField("ingest_date", DateType(), False),
])

# ------------------------------------------------------------------ silver
SILVER_PRODUCTS_SCHEMA = StructType([
    StructField("product_id", StringType(), False),
    StructField("product_title", StringType(), False),
    StructField("category", StringType(), False),       # main_category
    StructField("subcategory", StringType(), False),    # categories[1] (or main_category)
    StructField("store", StringType(), True),           # publisher / brand
    StructField("average_rating", DoubleType(), True),
    StructField("rating_number", IntegerType(), True),
    StructField("price", DoubleType(), True),
])

SILVER_CLEAN_SCHEMA = StructType([
    StructField("feedback_id", StringType(), False),
    StructField("source", StringType(), False),
    StructField("source_record_id", StringType(), False),
    StructField("product_id", StringType(), False),
    StructField("category", StringType(), False),
    StructField("user_id", StringType(), False),
    StructField("review_date", DateType(), False),
    StructField("rating", IntegerType(), False),
    StructField("review_title", StringType(), True),
    StructField("text_clean", StringType(), False),
    StructField("text_hash", StringType(), False),
    StructField("verified_purchase", BooleanType(), True),
    StructField("helpful_vote", IntegerType(), True),
    StructField("batch_id", StringType(), False),
    StructField("ingest_date", DateType(), False),
])

SILVER_REJECTED_SCHEMA = StructType([
    StructField("source", StringType(), False),
    StructField("source_record_id", StringType(), False),
    StructField("reason", StringType(), False),
    StructField("batch_id", StringType(), False),
    StructField("ingest_date", DateType(), False),
])

# ------------------------------------------------------------------ gold
# Output of the pandas_udf (one struct per review)
SCORE_SCHEMA = StructType([
    *(StructField(name, DoubleType()) for name in PROBABILITY_COLUMNS),
    StructField("error", StringType()),
])

GOLD_ENRICHED_SCHEMA = StructType([
    StructField("feedback_id", StringType(), False),
    StructField("sentiment", StringType(), True),
    StructField("confidence", DoubleType(), True),
    StructField("prob_neg", DoubleType(), True),
    StructField("prob_neu", DoubleType(), True),
    StructField("prob_pos", DoubleType(), True),
    StructField("model_name", StringType(), False),
    StructField("processed_at", TimestampType(), False),
    StructField("status", StringType(), False),
    StructField("batch_id", StringType(), False),       # partition column
])

GOLD_FAILURES_SCHEMA = StructType([
    StructField("feedback_id", StringType(), False),
    StructField("error_message", StringType(), True),
    StructField("attempts", IntegerType(), False),
    StructField("last_attempt_at", TimestampType(), False),
])

LLM_EXTRACTION_SCHEMA = StructType([
    StructField("feedback_id", StringType(), False),
    StructField("product", StringType(), True),
    StructField("issue_type", StringType(), True),
    StructField("complaint", StringType(), True),
    StructField("requested_action", StringType(), True),
    StructField("llm_model", StringType(), True),
    StructField("extracted_at", TimestampType(), True),
    StructField("status", StringType(), True),
])

# ------------------------------------------------------------------ PostgreSQL dq.check_results
DQ_RESULT_SCHEMA = StructType([
    StructField("run_id", StringType(), False),
    StructField("stage", StringType(), False),
    StructField("check_name", StringType(), False),
    StructField("passed", BooleanType(), False),
    StructField("details", StringType(), True),
    StructField("checked_at", TimestampType(), False),
])


def same_columns(actual: StructType, expected: StructType) -> bool:
    """Names and simple types match (nullability is ignored: Parquet makes everything nullable)."""
    def norm(schema):
        return sorted((f.name, f.dataType.simpleString()) for f in schema.fields)
    return norm(actual) == norm(expected)
