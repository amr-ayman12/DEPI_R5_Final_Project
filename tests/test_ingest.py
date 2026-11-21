import json
import sys
import urllib.error
from datetime import date, datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "jobs"))

# The tests below do not need Spark. If pyspark is not installed on this machine,
# replace it with an empty stand-in so that `import ingest` works.
try:
    import pyspark  # noqa: F401
except ImportError:
    for _name in ("pyspark", "pyspark.sql", "pyspark.sql.types"):
        sys.modules[_name] = MagicMock()

import ingest  # noqa: E402

UTC = timezone.utc
START = datetime(2026, 11, 1, 23, 59, 59, tzinfo=UTC)
END = datetime(2026, 11, 2, 23, 59, 59, tzinfo=UTC)
RUN_DATE = date(2026, 11, 2)
INGESTED_AT = datetime(2026, 11, 21, 12, 0, 0, tzinfo=UTC)
BATCH_ID = "b20261102"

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


def csv_row(record_id, updated):
    """A CSV row the way csv.DictReader gives it: every value is text."""
    return {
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
        "category": "Magazine Subscriptions",
        "source_record_id": record_id,
        "review_date": "2020-12-15",
        "source_updated_at": updated,
    }


def fake_response(payload):
    """Stand-in for what urllib.request.urlopen returns (used in a with block)."""
    response = MagicMock()
    response.__enter__.return_value.read.return_value = json.dumps(payload).encode("utf-8")
    return response


# ------------------------------------------------------------------ time window
@pytest.mark.parametrize("value, expected", [
    ("2026-11-01T23:59:59+00:00", False),  # exactly the start: already read by the previous run
    ("2026-11-02T00:00:00+00:00", True),
    ("2026-11-02T23:59:59+00:00", True),   # exactly the end: included
    ("2026-11-03T00:00:00+00:00", False),
])
def test_in_window_boundaries(value, expected):
    assert ingest.in_window(value, START, END) is expected


def test_filter_csv_rows_keeps_only_rows_inside_window():
    rows = [
        csv_row("MS-000001", "2026-11-01T00:00:00+00:00"),  # before
        csv_row("MS-000002", "2026-11-02T00:00:00+00:00"),  # inside
        csv_row("MS-000003", "2026-11-03T00:00:00+00:00"),  # after
    ]
    kept = ingest.filter_csv_rows(rows, START, END)
    assert [r["source_record_id"] for r in kept] == ["MS-000002"]


def test_filter_csv_rows_without_updated_column_fails():
    with pytest.raises(RuntimeError):
        ingest.filter_csv_rows([{"rating": "5.0"}], START, END)


def test_filter_csv_rows_empty_list():
    assert ingest.filter_csv_rows([], START, END) == []


# ------------------------------------------------------------------ bronze rows
def test_csv_to_bronze_rows_shape():
    rows = ingest.csv_to_bronze_rows(
        [csv_row("MS-000001", "2026-11-02T00:00:00+00:00")], RUN_DATE, INGESTED_AT, BATCH_ID
    )
    assert len(rows) == 1
    source, record_id, payload, raw_text, ingested_at, batch_id, ingest_date = rows[0]
    assert source == "csv"
    assert record_id == "MS-000001"
    assert json.loads(payload) == ORIGINAL
    assert raw_text is None
    assert ingested_at == INGESTED_AT
    assert batch_id == BATCH_ID
    assert ingest_date == RUN_DATE


def test_db_to_bronze_rows_valid_json_line():
    raw_line = json.dumps({**ORIGINAL, "category": "Magazine Subscriptions"})
    rows = ingest.db_to_bronze_rows([("MS-003501", raw_line)], RUN_DATE, INGESTED_AT, BATCH_ID)
    source, record_id, payload, raw_text, _, batch_id, ingest_date = rows[0]
    assert source == "jdbc"
    assert record_id == "MS-003501"
    assert json.loads(payload) == ORIGINAL
    assert raw_text is None
    assert batch_id == BATCH_ID
    assert ingest_date == RUN_DATE


def test_db_to_bronze_rows_line_that_is_not_json_goes_to_raw_text():
    rows = ingest.db_to_bronze_rows([("MS-003502", "this is not json")], RUN_DATE, INGESTED_AT, BATCH_ID)
    source, record_id, payload, raw_text, _, _, _ = rows[0]
    assert source == "jdbc"
    assert record_id == "MS-003502"
    assert payload is None
    assert raw_text == "this is not json"


def test_api_to_bronze_rows_shape():
    item = {**ORIGINAL, "category": "Magazine Subscriptions", "source_record_id": "MS-002001",
            "review_date": "2020-12-15", "source_updated_at": "2026-11-02T00:00:00+00:00"}
    rows = ingest.api_to_bronze_rows([item], RUN_DATE, INGESTED_AT, BATCH_ID)
    source, record_id, payload, raw_text, _, batch_id, ingest_date = rows[0]
    assert source == "api"
    assert record_id == "MS-002001"
    assert json.loads(payload) == ORIGINAL
    assert raw_text is None
    assert batch_id == BATCH_ID
    assert ingest_date == RUN_DATE


# ------------------------------------------------------------------ API reading
def test_get_json_with_retry_fails_after_three_attempts():
    with patch("ingest.urllib.request.urlopen",
               side_effect=urllib.error.URLError("down")) as urlopen, \
         patch("ingest.time.sleep") as sleep:
        with pytest.raises(urllib.error.URLError):
            ingest.get_json_with_retry("http://example.test/reviews", retries=3)
    assert urlopen.call_count == 3
    assert sleep.call_count == 2  # it waits between attempts, not after the last one


def test_get_json_with_retry_recovers_on_second_attempt():
    with patch("ingest.urllib.request.urlopen",
               side_effect=[urllib.error.URLError("down"), fake_response({"ok": True})]) as urlopen, \
         patch("ingest.time.sleep"):
        result = ingest.get_json_with_retry("http://example.test/reviews", retries=3)
    assert result == {"ok": True}
    assert urlopen.call_count == 2


def test_read_api_items_reads_every_page_and_passes_updated_after():
    pages = [
        {"data": [{"id": 1}, {"id": 2}], "total_pages": 2},
        {"data": [{"id": 3}], "total_pages": 2},
    ]
    with patch("ingest.get_json_with_retry", side_effect=pages) as get:
        items = ingest.read_api_items(
            "http://example.test/reviews", page_size=2, updated_after="2026-11-01T23:59:59+00:00"
        )
    assert items == [{"id": 1}, {"id": 2}, {"id": 3}]
    urls = [call.args[0] for call in get.call_args_list]
    assert "page=1" in urls[0] and "page=2" in urls[1]
    assert all("updated_after=" in url for url in urls)