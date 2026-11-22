from datetime import date, datetime, timezone
import pytest
from pyspark.sql import SparkSession

from jobs.clean import (
    BRONZE_SCHEMA,
    SILVER_PRODUCTS_SCHEMA,
    clean_text,
    compute_feedback_id,
    compute_text_hash,
    transform_bronze_to_silver,
)


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder
        .master("local[1]")
        .appName("test-silver-clean")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


################ 1. Text Normalization & Hashing Tests ##############################
def test_clean_text_strips_html_urls_and_normalizes_whitespace():
    raw = "  Great   magazine!<br /><br />Visit https://example.com/sub &amp; www.test.org for &quot;deals&quot;.  "
    assert clean_text(raw) == 'Great magazine! Visit & for "deals".'

def test_clean_text_normalizes_unicode_and_invisible_chars():
    raw = "ＡＢＣ\u200b\ufeff   123\n\t\r  review"
    assert clean_text(raw) == "ABC 123 review"


def test_clean_text_returns_none_when_empty_after_cleaning():
    assert clean_text(None) is None
    assert clean_text("   <br />  https://only-url.com  ") is None


def test_hashing_matches_schema_specification():
    t_hash = compute_text_hash("Great Issue")
    assert len(t_hash) == 64
    assert t_hash == compute_text_hash("great issue")  # sha256(lower(text_clean))

    fb_id = compute_feedback_id("B001", "U001", t_hash)
    assert len(fb_id) == 64
    assert fb_id != compute_feedback_id("B002", "U001", t_hash)



#################### 2. Validation Rules, Deduplication & Reconciliation Tests ##########################
def _make_payload(
    rating=5.0,
    title="Nice",
    text="Love reading this every month!",
    asin="B001",
    parent_asin="P001",
    user_id="U001",
    timestamp=1600000000000,  # 2020-09-13 UTC
    helpful_vote=2,
    verified_purchase=True,
):
    return {
        "rating": rating,
        "title": title,
        "text": text,
        "images": [],
        "asin": asin,
        "parent_asin": parent_asin,
        "user_id": user_id,
        "timestamp": timestamp,
        "helpful_vote": helpful_vote,
        "verified_purchase": verified_purchase,
    }


def test_validation_rules_dedup_and_reconciliation(spark):
    run_date = date(2026, 11, 1)
    ingested_at = datetime(2026, 11, 1, 12, 0, tzinfo=timezone.utc)
    batch_id = "b20261101"

    products_df = spark.createDataFrame(
        [("P001", "National Geographic", "Magazine Subscriptions", "NatGeo", 4.7, 1200, 19.99)],
        schema=SILVER_PRODUCTS_SCHEMA,
    )

    future_ts = int(datetime(2026, 11, 5, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)

    bronze_rows = [
        # Valid row 1
        ("csv", "MS-000001", _make_payload(user_id="U1", text="Amazing <br /> content!"), None, ingested_at, batch_id, run_date),
        # Duplicate of row 1 (same product_id, user_id, normalized text)
        ("api", "MS-000002", _make_payload(user_id="U1", text="  amazing   content! "), None, ingested_at, batch_id, run_date),
        # 1. malformed_record
        ("jdbc", "MS-000003", None, "{bad json", ingested_at, batch_id, run_date),
        # 2. missing_id (empty user_id)
        ("csv", "MS-000004", _make_payload(user_id=""), None, ingested_at, batch_id, run_date),
        # 3. missing_product (None parent_asin)
        ("csv", "MS-000005", _make_payload(parent_asin=None), None, ingested_at, batch_id, run_date),
        # 4. unknown_product
        ("csv", "MS-000006", _make_payload(parent_asin="P_UNKNOWN"), None, ingested_at, batch_id, run_date),
        # 5. empty_text
        ("csv", "MS-000007", _make_payload(text="<br />   "), None, ingested_at, batch_id, run_date),
        # 6. bad_date (before 1995)
        ("csv", "MS-000008", _make_payload(timestamp=1000), None, ingested_at, batch_id, run_date),
        # 7. future_date (after run_date 2026-11-01)
        ("csv", "MS-000009", _make_payload(timestamp=future_ts), None, ingested_at, batch_id, run_date),
        # 8. bad_rating (rating = 6.0)
        ("csv", "MS-000010", _make_payload(rating=6.0), None, ingested_at, batch_id, run_date),
    ]

    bronze_df = spark.createDataFrame(bronze_rows, schema=BRONZE_SCHEMA)
    clean_df, rejected_df, metrics = transform_bronze_to_silver(bronze_df, products_df, run_date)

    # Check reconciliation: 10 raw = 1 clean + 8 rejected + 1 duplicate
    assert metrics == {"raw": 10, "clean": 1, "rejected": 8, "duplicates": 1}

    clean_rows = clean_df.collect()
    assert len(clean_rows) == 1
    assert clean_rows[0]["source_record_id"] == "MS-000001"
    assert clean_rows[0]["text_clean"] == "Amazing content!"
    assert clean_rows[0]["category"] == "Magazine Subscriptions"

    reasons_by_id = {r["source_record_id"]: r["reason"] for r in rejected_df.collect()}
    assert reasons_by_id == {
        "MS-000003": "malformed_record",
        "MS-000004": "missing_id",
        "MS-000005": "missing_product",
        "MS-000006": "unknown_product",
        "MS-000007": "empty_text",
        "MS-000008": "bad_date",
        "MS-000009": "future_date",
        "MS-000010": "bad_rating",
    }