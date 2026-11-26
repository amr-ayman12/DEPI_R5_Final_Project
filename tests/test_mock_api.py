"""Mock API contract: pagination, incremental filters, cursor, single record, health, failures."""
import pytest

fastapi = pytest.importorskip("fastapi")
from fastapi.testclient import TestClient  # noqa: E402

from mock_api import main as api  # noqa: E402

client = TestClient(api.app)


def test_health_and_dataset():
    r = client.get("/health")
    assert r.status_code == 200 and r.json()["total_reviews"] == 1500


def test_pagination_covers_every_record_once():
    seen, page = [], 1
    while True:
        body = client.get("/reviews", params={"page": page, "page_size": 400}).json()
        seen += [x["source_record_id"] for x in body["data"]]
        if page >= body["total_pages"]:
            break
        page += 1
    assert len(seen) == len(set(seen)) == 1500
    assert seen[0] == "MS-002001" and seen[-1] == "MS-003500"


def test_incremental_window_filter():
    body = client.get("/reviews", params={"page_size": 1000, "updated_after": "2026-11-01T23:59:59+00:00",
                                          "updated_before": "2026-11-02T23:59:59+00:00"}).json()
    assert body["total_reviews"] > 0
    assert all(x["source_updated_at"].startswith("2026-11-02") for x in body["data"])


def test_cursor_paging_and_single_record():
    body = client.get("/reviews", params={"page_size": 2, "cursor": "MS-002001"}).json()
    assert [x["source_record_id"] for x in body["data"]] == ["MS-002002", "MS-002003"]
    assert body["next_cursor"] == "MS-002003"
    assert client.get("/reviews/MS-002010").json()["source_record_id"] == "MS-002010"
    assert client.get("/reviews/NOPE").status_code == 404


def test_validation_errors_and_simulated_failure(monkeypatch):
    assert client.get("/reviews", params={"page": 0}).status_code == 422
    assert client.get("/reviews", params={"updated_after": "yesterday"}).status_code == 422
    monkeypatch.setenv("API_FAILURE_RATE", "1")
    assert client.get("/reviews").status_code == 503
