"""Build raw_payload (the original Amazon review) from each ingestion source."""
import json

# The 10 original fields of an Amazon review, with their original names
ORIGINAL_FIELDS = [
    "rating", "title", "text", "images", "asin", "parent_asin",
    "user_id", "timestamp", "helpful_vote", "verified_purchase",
]


def payload_from_csv_row(row):
    """Turn one CSV row (all values are text) back into the original review types."""
    verified = row["verified_purchase"]
    if verified not in ("True", "False"):
        raise ValueError(f"Unexpected verified_purchase value: {verified!r}")

    return {
        "rating": float(row["rating"]),
        "title": row["title"],
        "text": row["text"],
        "images": json.loads(row["images"]),
        "asin": row["asin"],
        "parent_asin": row["parent_asin"],
        "user_id": row["user_id"],
        "timestamp": int(row["timestamp"]),
        "helpful_vote": int(row["helpful_vote"]),
        "verified_purchase": verified == "True",
    }
    

def payload_from_api_item(item):
    """API items already have the original types; keep only the 10 original fields."""
    return {field: item[field] for field in ORIGINAL_FIELDS}
    

def payload_from_db_raw_line(raw_line):
    """The DB keeps the original line in raw_line: parse it, keep the 10 original fields."""
    record = json.loads(raw_line)
    return {field: record[field] for field in ORIGINAL_FIELDS}