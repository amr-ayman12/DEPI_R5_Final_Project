"""Mock "Customer Feedback REST API" (Person 2).

Serves the API partition of the project's real dataset (source_data/api_source.jsonl by
default, MS-002001..MS-003500 of Magazine_Subscriptions.jsonl) like an external vendor API:
JSON, stable ids, page/page_size pagination, incremental `updated_after` filter, cursor
paging, health check, OpenAPI docs and optional transient-failure simulation for testing
the ingestion retry logic.

The original response contract used by jobs/ingest.py is unchanged:
    {"page", "page_size", "total_reviews", "total_pages", "data": [...]}
"""
from __future__ import annotations

import json
import os
import random
from datetime import datetime
from pathlib import Path
from threading import Lock

from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import JSONResponse

DEFAULT_DATA = Path(__file__).resolve().parent.parent / "source_data" / "api_source.jsonl"
DATA_PATH = Path(os.environ.get("API_DATA_FILE") or DEFAULT_DATA)

app = FastAPI(
    title="Customer Feedback Mock API",
    description=(
        "Mock vendor API that serves the project's API partition of the Amazon Reviews 2023 "
        "(Magazine_Subscriptions) sample. Supports page/page_size pagination, an incremental "
        "`updated_after` filter and cursor paging."
    ),
    version="1.1.0",
)

_cache: dict = {"mtime": None, "reviews": [], "by_id": {}}
_lock = Lock()


def load_reviews() -> list[dict]:
    """Load (and cache until the file changes) the reviews, sorted by stable id."""
    if not DATA_PATH.exists():
        raise HTTPException(status_code=503, detail=f"API dataset not found: {DATA_PATH.name}")
    mtime = DATA_PATH.stat().st_mtime
    with _lock:
        if _cache["mtime"] != mtime:
            reviews = []
            with DATA_PATH.open("r", encoding="utf-8") as file:
                for line in file:
                    if line.strip():
                        reviews.append(json.loads(line))
            reviews.sort(key=lambda r: r["source_record_id"])
            _cache.update(mtime=mtime, reviews=reviews,
                          by_id={r["source_record_id"]: r for r in reviews})
        return _cache["reviews"]


def maybe_fail():
    """Simulate a flaky upstream: API_FAILURE_RATE=0.2 -> ~20% of calls return HTTP 503."""
    rate = float(os.environ.get("API_FAILURE_RATE", "0") or 0)
    if rate > 0 and random.random() < rate:
        raise HTTPException(status_code=503, detail="Simulated transient upstream failure")


def parse_ts(value: str | None, name: str):
    if value is None:
        return None
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        raise HTTPException(status_code=422, detail=f"{name} must be an ISO-8601 timestamp")


@app.get("/", tags=["General"])
def home():
    """Check whether the API is running."""
    return {"message": "Customer Feedback API is running!", "docs": "/docs"}


@app.get("/health", tags=["General"])
def health():
    reviews = load_reviews()
    return {"status": "ok", "dataset": DATA_PATH.name, "total_reviews": len(reviews)}


@app.get("/reviews", tags=["Reviews"])
def get_reviews(
    page: int = Query(1, ge=1, description="Page number to retrieve."),
    page_size: int = Query(100, ge=1, le=1000, description="Number of reviews per page (maximum 1000)."),
    updated_after: str | None = Query(None, description="Only reviews with source_updated_at after this ISO timestamp."),
    updated_before: str | None = Query(None, description="Only reviews with source_updated_at up to (and including) this ISO timestamp."),
    cursor: str | None = Query(None, description="Return reviews whose source_record_id is greater than this cursor (alternative to page)."),
):
    """Retrieve customer reviews with pagination and optional incremental filtering."""
    maybe_fail()
    after = parse_ts(updated_after, "updated_after")
    before = parse_ts(updated_before, "updated_before")
    reviews = load_reviews()
    if after or before:
        reviews = [
            r for r in reviews
            if (after is None or datetime.fromisoformat(r["source_updated_at"]) > after)
            and (before is None or datetime.fromisoformat(r["source_updated_at"]) <= before)
        ]
    if cursor:
        reviews = [r for r in reviews if r["source_record_id"] > cursor]
        start = 0
    else:
        start = (page - 1) * page_size
    selected = reviews[start:start + page_size]
    total_pages = (len(reviews) + page_size - 1) // page_size
    has_more = start + page_size < len(reviews)
    return {
        "page": 1 if cursor else page,
        "page_size": page_size,
        "total_reviews": len(reviews),
        "total_pages": total_pages,
        "has_more": has_more,
        "next_cursor": selected[-1]["source_record_id"] if selected and has_more else None,
        "data": selected,
    }


@app.get("/reviews/{review_id}", tags=["Reviews"])
def get_review(review_id: str):
    """Retrieve one review by its stable id (e.g. MS-002001)."""
    maybe_fail()
    load_reviews()
    review = _cache["by_id"].get(review_id)
    if review is None:
        return JSONResponse(status_code=404, content={"detail": f"Review {review_id} not found"})
    return review
