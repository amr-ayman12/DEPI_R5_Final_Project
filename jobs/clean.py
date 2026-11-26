import argparse
import hashlib
import html
import os
import re
import sys
import unicodedata
from datetime import date, datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))  # project root -> `common`

from pyspark.sql import DataFrame, SparkSession, Window  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql.types import (  # noqa: E402
    DateType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from common import config  # noqa: E402
###################### Schema (shared contract: common/schemas.py) ######################
from common.schemas import (  # noqa: E402,F401
    PAYLOAD_SCHEMA,
    SILVER_CLEAN_SCHEMA,
    SILVER_PRODUCTS_SCHEMA,
    SILVER_REJECTED_SCHEMA,
)

# Bronze with raw_payload already parsed into a struct (used by unit tests / fixtures).
# On disk bronze stores raw_payload as JSON text (common.schemas.BRONZE_SCHEMA);
# transform_bronze_to_silver accepts both.
BRONZE_SCHEMA = StructType([
    StructField("source", StringType(), False),
    StructField("source_record_id", StringType(), False),
    StructField("raw_payload", PAYLOAD_SCHEMA, True),
    StructField("raw_text", StringType(), True),
    StructField("ingested_at", TimestampType(), False),
    StructField("batch_id", StringType(), False),
    StructField("ingest_date", DateType(), False),
])

#UTC in milliseconds (lower bound for valid review timestamps)
MIN_VALID_TIMESTAMP_MS = 788918400000

# Pre-compiled regex patterns for text normalization
HTML_TAG_RE = re.compile(r"<[^>]+>")
URL_RE = re.compile(r"(?:https?://|www\.)\S+", re.IGNORECASE)
INVISIBLE_CHARS_RE = re.compile(r"[\u200b-\u200f\u202a-\u202e\ufeff\ufffd]")
WHITESPACE_RE = re.compile(r"\s+")


################### Pure-Python Text Normalization & Hashing Helpers ####################
def clean_text(raw: str | None) -> str | None:
    """Clean HTML, URLs, Unicode artifacts, and normalize whitespace."""
    if raw is None:
        return None

    # 1. Decode HTML entities (&amp;, &quot;, &#39;, &nbsp;)
    text = html.unescape(str(raw))

    # 2. Strip HTML tags (<br />, <p>, <a href=...>, etc.) with a space separator
    text = HTML_TAG_RE.sub(" ", text)

    # 3. Remove URLs (http://, https://, www.)
    text = URL_RE.sub(" ", text)

    # 4. Unicode NFKC normalization + strip invisible/control characters
    text = unicodedata.normalize("NFKC", text)
    text = INVISIBLE_CHARS_RE.sub("", text)
    text = "".join(ch if (ch.isprintable() or ch.isspace()) else " " for ch in text)

    # 5. Collapse consecutive whitespace into single spaces and trim
    text = WHITESPACE_RE.sub(" ", text).strip()

    return text if text else None


def compute_text_hash(cleaned_text: str) -> str:
    """sha256(lower(text_clean)) as defined in schema.sql."""
    return hashlib.sha256(cleaned_text.lower().encode("utf-8")).hexdigest()


def compute_feedback_id(product_id: str, user_id: str, text_hash: str) -> str:
    """sha256(product_id | user_id | text_hash) as defined in schema.sql."""
    composite = f"{product_id}|{user_id}|{text_hash}"
    return hashlib.sha256(composite.encode("utf-8")).hexdigest()


clean_text_udf = F.udf(clean_text, StringType())


##################### Product Dimension Builder ##########################
def resolve_meta_path(explicit_path: str | None) -> Path | None:
    """Locate meta_Magazine_Subscriptions.jsonl across common repo locations."""
    if explicit_path:
        p = Path(explicit_path)
        return p if p.exists() else None

    candidates = [
        Path("/opt/project/data/raw/meta_Magazine_Subscriptions.jsonl"),
        Path("data/raw/meta_Magazine_Subscriptions.jsonl"),
        Path("/opt/project/source_data/meta_Magazine_Subscriptions.jsonl"),
        Path("source_data/meta_Magazine_Subscriptions.jsonl"),
        Path("/opt/project/meta_Magazine_Subscriptions.jsonl"),
        Path("meta_Magazine_Subscriptions.jsonl"),
    ]
    for candidate in candidates:
        if candidate.exists():
            return candidate
    return None


def build_products_df(spark: SparkSession, meta_path: Path) -> DataFrame:
    """Read meta JSONL and build the silver.products dimension DataFrame."""
    raw_meta = spark.read.json(str(meta_path))

    # Ensure optional columns exist even if absent in a small test fixture
    for col_name, dtype in [
        ("parent_asin", "string"),
        ("title", "string"),
        ("main_category", "string"),
        ("categories", "array<string>"),
        ("store", "string"),
        ("average_rating", "double"),
        ("rating_number", "int"),
        ("price", "double"),
    ]:
        if col_name not in raw_meta.columns:
            raw_meta = raw_meta.withColumn(col_name, F.lit(None).cast(dtype))

    main_category = F.coalesce(F.nullif(F.trim(F.col("main_category")), F.lit("")), F.lit("Unknown"))
    products = (
        raw_meta
        .filter(F.col("parent_asin").isNotNull() & (F.trim(F.col("parent_asin")) != ""))
        .select(
            F.trim(F.col("parent_asin")).alias("product_id"),
            F.coalesce(
                F.nullif(clean_text_udf(F.col("title")), F.lit("")),
                F.lit("Untitled Product"),
            ).alias("product_title"),
            main_category.alias("category"),
            # Amazon sub-category (categories[1]); products without one keep the main category
            F.coalesce(
                F.nullif(F.trim(F.element_at(F.col("categories").cast("array<string>"), 2)), F.lit("")),
                main_category,
            ).alias("subcategory"),
            F.nullif(F.trim(F.col("store")), F.lit("")).alias("store"),
            F.col("average_rating").cast("double").alias("average_rating"),
            F.col("rating_number").cast("int").alias("rating_number"),
            F.col("price").cast("double").alias("price"),
        )
        .dropDuplicates(["product_id"])
    )
    return products


############### Core Validation, Cleaning & Deduplication Transform #####################
def transform_bronze_to_silver(
    bronze_df: DataFrame,
    products_df: DataFrame | None,
    run_date: date,
    existing_ids_df: DataFrame | None = None,
) -> tuple[DataFrame, DataFrame, dict[str, int]]:
    """
    Validate, clean, and deduplicate a Bronze DataFrame for a given run_date.

    existing_ids_df: feedback_id values already stored in OTHER Silver partitions; reviews
    that match are counted as duplicates, so Silver stays unique across batches.

    Returns:
        (clean_df, rejected_df, metrics_dict)
    """
    # Support raw_payload stored either as StructType or JSON string
    if isinstance(bronze_df.schema["raw_payload"].dataType, StringType):
        bronze_df = bronze_df.withColumn(
            "raw_payload", F.from_json(F.col("raw_payload"), PAYLOAD_SCHEMA)
        )

    raw_count = bronze_df.count()
    if raw_count == 0:
        spark = bronze_df.sparkSession
        empty_clean = spark.createDataFrame([], schema=SILVER_CLEAN_SCHEMA)
        empty_rejected = spark.createDataFrame([], schema=SILVER_REJECTED_SCHEMA)
        return empty_clean, empty_rejected, {
            "raw": 0, "clean": 0, "rejected": 0, "duplicates": 0
        }

    # Extract fields from raw_payload
    extracted = (
        bronze_df
        .withColumn("p_rating", F.col("raw_payload.rating").cast("double"))
        .withColumn("p_title", F.col("raw_payload.title").cast("string"))
        .withColumn("p_text", F.col("raw_payload.text").cast("string"))
        .withColumn("p_product_id", F.trim(F.col("raw_payload.parent_asin").cast("string")))
        .withColumn("p_user_id", F.trim(F.col("raw_payload.user_id").cast("string")))
        .withColumn("p_timestamp_ms", F.col("raw_payload.timestamp").cast("long"))
        .withColumn("p_helpful_vote", F.col("raw_payload.helpful_vote").cast("int"))
        .withColumn("p_verified", F.col("raw_payload.verified_purchase").cast("boolean"))
        .withColumn("text_clean", clean_text_udf(F.col("p_text")))
        .withColumn("review_title", clean_text_udf(F.col("p_title")))
        .withColumn(
            "review_date",
            F.when(
                F.col("p_timestamp_ms").isNotNull() & (F.col("p_timestamp_ms") >= MIN_VALID_TIMESTAMP_MS),
                F.to_date(F.from_unixtime(F.col("p_timestamp_ms") / F.lit(1000.0))),
            ).otherwise(F.lit(None).cast("date")),
        )
    )

    # Left-join product catalog to check unknown_product and bring category
    if products_df is not None:
        known_products = products_df.select(
            F.col("product_id").alias("known_product_id"),
            F.col("category").alias("prod_category"),
        )
        enriched = extracted.join(
            F.broadcast(known_products),
            extracted["p_product_id"] == known_products["known_product_id"],
            how="left",
        )
        unknown_product_cond = F.col("known_product_id").isNull()
    else:
        enriched = extracted.withColumn("prod_category", F.lit("Magazine Subscriptions"))
        unknown_product_cond = F.lit(False)

    # Evaluate the 8 rejection rules in strict schema priority order (first broken rule wins)
    run_date_lit = F.lit(run_date.isoformat()).cast("date")

    reject_reason_expr = (
        F.when(F.col("raw_payload").isNull(), F.lit("malformed_record"))
        .when(
            F.col("source_record_id").isNull()
            | (F.trim(F.col("source_record_id")) == "")
            | F.col("p_user_id").isNull()
            | (F.col("p_user_id") == ""),
            F.lit("missing_id"),
        )
        .when(
            F.col("p_product_id").isNull() | (F.col("p_product_id") == ""),
            F.lit("missing_product"),
        )
        .when(unknown_product_cond, F.lit("unknown_product"))
        .when(
            F.col("text_clean").isNull() | (F.length(F.col("text_clean")) == 0),
            F.lit("empty_text"),
        )
        .when(
            F.col("p_timestamp_ms").isNull()
            | (F.col("p_timestamp_ms") < MIN_VALID_TIMESTAMP_MS)
            | F.col("review_date").isNull(),
            F.lit("bad_date"),
        )
        .when(F.col("review_date") > run_date_lit, F.lit("future_date"))
        .when(
            F.col("p_rating").isNull()
            | F.isnan(F.col("p_rating"))
            | (F.col("p_rating") < 1.0)
            | (F.col("p_rating") > 5.0)
            | ((F.col("p_rating") % 1.0) != 0.0),
            F.lit("bad_rating"),
        )
        .otherwise(F.lit(None).cast("string"))
    )

    evaluated = enriched.withColumn("reject_reason", reject_reason_expr).cache()

    # Split rejected records
    rejected_df = (
        evaluated
        .filter(F.col("reject_reason").isNotNull())
        .select(
            F.col("source"),
            F.coalesce(F.col("source_record_id"), F.lit("UNKNOWN")).alias("source_record_id"),
            F.col("reject_reason").alias("reason"),
            F.col("batch_id"),
            F.col("ingest_date"),
        )
    )
    rejected_count = rejected_df.count()

    # Build hashes & deduplicate valid records on feedback_id
    valid_candidates = (
        evaluated
        .filter(F.col("reject_reason").isNull())
        .withColumn("text_hash", F.sha2(F.lower(F.col("text_clean")), 256))
        .withColumn(
            "feedback_id",
            F.sha2(
                F.concat_ws("|", F.col("p_product_id"), F.col("p_user_id"), F.col("text_hash")),
                256,
            ),
        )
    )

    dedup_window = Window.partitionBy("feedback_id").orderBy(
        F.col("p_timestamp_ms").asc(),
        F.col("source_record_id").asc(),
    )

    ranked = valid_candidates.withColumn("_rn", F.row_number().over(dedup_window))
    first_per_key = ranked.filter(F.col("_rn") == 1)
    if existing_ids_df is not None:
        first_per_key = first_per_key.join(
            existing_ids_df.select("feedback_id").distinct(), "feedback_id", "left_anti"
        )

    clean_df = (
        first_per_key
        .select(
            F.col("feedback_id"),
            F.col("source"),
            F.col("source_record_id"),
            F.col("p_product_id").alias("product_id"),
            F.coalesce(F.col("prod_category"), F.lit("Unknown")).alias("category"),
            F.col("p_user_id").alias("user_id"),
            F.col("review_date"),
            F.col("p_rating").cast("int").alias("rating"),
            F.col("review_title"),
            F.col("text_clean"),
            F.col("text_hash"),
            F.col("p_verified").alias("verified_purchase"),
            F.when(F.col("p_helpful_vote") < 0, F.lit(0))
            .otherwise(F.coalesce(F.col("p_helpful_vote"), F.lit(0)))
            .cast("int")
            .alias("helpful_vote"),
            F.col("batch_id"),
            F.col("ingest_date"),
        )
    )

    clean_df = clean_df.cache()
    clean_count = clean_df.count()
    duplicate_count = raw_count - rejected_count - clean_count

    metrics = {
        "raw": raw_count,
        "clean": clean_count,
        "rejected": rejected_count,
        "duplicates": duplicate_count,
    }
    return clean_df, rejected_df, metrics



#################### Entrypoint #################################
def write_partition(df: DataFrame, path: str, run_date_str: str, expected: int) -> None:
    """Replace only this run date's partition (dynamic overwrite), then verify the read-back."""
    df.coalesce(1).write.mode("overwrite").partitionBy("ingest_date").parquet(path)
    written = (
        df.sparkSession.read.parquet(path)
        .filter(F.col("ingest_date") == F.lit(run_date_str).cast("date"))
        .count()
    )
    if written != expected:
        raise RuntimeError(f"Read-back mismatch at {path}: expected {expected}, got {written}")
    print(f"[INFO] Verified {written} rows at {path}/ingest_date={run_date_str}")


def clear_partition(path: str, run_date_str: str) -> None:
    """A rerun that now produces 0 rows must not leave the previous run's rows behind."""
    import shutil
    part = Path(path) / f"ingest_date={run_date_str}"
    if part.exists():
        shutil.rmtree(part)
        print(f"[INFO] Removed stale partition {part}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Clean and deduplicate Bronze reviews into Silver Parquet")
    parser.add_argument("--date", required=True, help="Run date in YYYY-MM-DD format")
    parser.add_argument("--bronze-path", default=config.BRONZE_PATH, help="Bronze Parquet path")
    parser.add_argument("--silver-path", default=config.SILVER_ROOT, help="Silver output base directory")
    parser.add_argument("--meta-path", default=None, help="Path to meta_Magazine_Subscriptions.jsonl")
    parser.add_argument("--run-id", default=None)
    args = parser.parse_args()

    from common.runlog import JobRun, default_run_id
    from common.spark_session import get_spark

    run_date = date.fromisoformat(args.date)
    run_date_str = run_date.isoformat()
    run_id = args.run_id or default_run_id("clean", run_date)
    spark = get_spark(f"silver-cleaning-{run_date_str}")

    try:
        with JobRun(spark, run_id, "clean", run_date) as run:
            bronze_base = Path(args.bronze_path)
            partition_path = bronze_base / f"ingest_date={run_date_str}"
            clean_out = str(Path(args.silver_path) / "feedback_clean")
            rejected_out = str(Path(args.silver_path) / "feedback_rejected")
            if not bronze_base.exists() or not partition_path.exists():
                print(f"[INFO] No Bronze partition found at {partition_path}; nothing to clean.")
                clear_partition(clean_out, run_date_str)
                clear_partition(rejected_out, run_date_str)
                run.rows_in = run.rows_out = 0
                return

            bronze_df = (
                spark.read.parquet(str(bronze_base))
                .filter(F.col("ingest_date") == F.lit(run_date_str).cast("date"))
            )

            meta_file = resolve_meta_path(args.meta_path or config.META_PATH)
            products_df = None
            if meta_file is not None:
                print(f"[INFO] Loading product catalog from {meta_file}")
                products_df = build_products_df(spark, meta_file).cache()
                products_out = str(Path(args.silver_path) / "products")
                products_df.coalesce(1).write.mode("overwrite").parquet(products_out)
                print(f"[INFO] Wrote {products_df.count()} products to {products_out}")
            else:
                raise FileNotFoundError("meta_Magazine_Subscriptions.jsonl not found: cannot validate products")

            # feedback_ids already in Silver from OTHER run dates -> cross-batch duplicates
            existing_ids = None
            if Path(clean_out).exists() and any(Path(clean_out).glob("ingest_date=*")):
                existing_ids = (
                    spark.read.parquet(clean_out)
                    .filter(F.col("ingest_date") != F.lit(run_date_str).cast("date"))
                    .select("feedback_id")
                )

            clean_df, rejected_df, metrics = transform_bronze_to_silver(
                bronze_df, products_df, run_date, existing_ids
            )

            # Verify batch reconciliation invariant: raw == clean + rejected + duplicates
            reconciled = metrics["clean"] + metrics["rejected"] + metrics["duplicates"]
            if metrics["raw"] != reconciled or metrics["duplicates"] < 0:
                raise RuntimeError(
                    f"Batch reconciliation mismatch: raw={metrics['raw']} != "
                    f"clean({metrics['clean']}) + rejected({metrics['rejected']}) + duplicates({metrics['duplicates']})"
                )
            print(
                f"[INFO] Reconciliation passed for {run_date_str}: "
                f"raw={metrics['raw']} | clean={metrics['clean']} | "
                f"rejected={metrics['rejected']} | duplicates={metrics['duplicates']}"
            )
            if metrics["rejected"]:
                rejected_df.groupBy("reason").count().orderBy("reason").show(truncate=False)

            if metrics["clean"] > 0:
                write_partition(clean_df, clean_out, run_date_str, metrics["clean"])
            else:
                clear_partition(clean_out, run_date_str)
            if metrics["rejected"] > 0:
                write_partition(rejected_df, rejected_out, run_date_str, metrics["rejected"])
            else:
                clear_partition(rejected_out, run_date_str)

            run.rows_in, run.rows_out = metrics["raw"], metrics["clean"]
            run.details.update(metrics)
    except Exception as exc:
        print(f"[ERROR] Silver cleaning failed: {exc}", file=sys.stderr)
        spark.stop()
        sys.exit(1)

    spark.stop()


if __name__ == "__main__":
    main()
