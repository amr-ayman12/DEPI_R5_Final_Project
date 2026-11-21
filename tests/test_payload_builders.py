import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "jobs"))

from payload_builders import (
    ORIGINAL_FIELDS,
    payload_from_api_item,
    payload_from_csv_row,
    payload_from_db_raw_line,
)

# One real review, in its original types
ORIGINAL = {
    "rating": 5.0,
    "title": "Great pictures and recipes",
    "text": "Wonderful recipes in this magazine.",
    "images": [],
    "asin": "B00HLSSQKK",
    "parent_asin": "B00HLSSQKK",
    "user_id": "AE7Y5RLYIKHOZB5NKKOEKYG2SPSQ",
    "timestamp": 1608046142433,
    "helpful_vote": 0,
    "verified_purchase": True,
}

EXTRAS = {
    "category": "Magazine Subscriptions",
    "source_record_id": "MS-000001",
    "review_date": "2020-12-15",
    "source_updated_at": "2026-11-01T00:00:00+00:00",
}


def csv_row(**overrides):
    """The same review as the CSV gives it: every value is text."""
    row = {
        "rating": "5.0",
        "title": ORIGINAL["title"],
        "text": ORIGINAL["text"],
        "images": "[]",
        "asin": ORIGINAL["asin"],
        "parent_asin": ORIGINAL["parent_asin"],
        "user_id": ORIGINAL["user_id"],
        "timestamp": "1608046142433",
        "helpful_vote": "0",
        "verified_purchase": "True",
        **EXTRAS,
    }
    row.update(overrides)
    return row


def test_csv_row_returns_original_types():
    assert payload_from_csv_row(csv_row()) == ORIGINAL


def test_csv_row_false_verified_purchase():
    payload = payload_from_csv_row(csv_row(verified_purchase="False"))
    assert payload["verified_purchase"] is False


def test_csv_row_rejects_unexpected_verified_value():
    with pytest.raises(ValueError):
        payload_from_csv_row(csv_row(verified_purchase="yes"))


def test_api_item_keeps_only_original_fields():
    payload = payload_from_api_item({**ORIGINAL, **EXTRAS})
    assert payload == ORIGINAL
    assert list(payload) == ORIGINAL_FIELDS


def test_db_raw_line_keeps_only_original_fields():
    raw_line = json.dumps({**ORIGINAL, **EXTRAS})
    assert payload_from_db_raw_line(raw_line) == ORIGINAL