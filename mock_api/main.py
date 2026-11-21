
from fastapi import FastAPI, Query
from pathlib import Path
import json

app = FastAPI(
    title="Customer Feedback Mock API",
    description="API for retrieving customer reviews with pagination and incremental loading.",
    version="1.0.0"
)

DATA_PATH = Path(__file__).resolve().parent.parent / "source_data" / "api_source.jsonl"


def load_reviews():
    """Load customer reviews from the prepared JSONL dataset."""
    reviews = []

    with DATA_PATH.open("r", encoding="utf-8") as file:
        for line in file:
            reviews.append(json.loads(line))

    return reviews


@app.get("/", tags=["General"])
def home():
    """Check whether the API is running."""
    return {
        "message": "Customer Feedback API is running!"
    }


@app.get("/reviews", tags=["Reviews"])
def get_reviews(
    page: int = Query(
        1,
        ge=1,
        description="Page number to retrieve."
    ),
    page_size: int = Query(
        100,
        ge=1,
        le=1000,
        description="Number of reviews per page (maximum 1000)."
    ),
    updated_after: str | None = Query(
        None,
        description="Return reviews updated after this timestamp."
    )
):
    """Retrieve customer reviews with pagination and optional date filtering."""

    reviews = load_reviews()

    if updated_after:
        reviews = [
            review for review in reviews
            if review["source_updated_at"] > updated_after
        ]

    start = (page - 1) * page_size
    end = start + page_size

    selected_reviews = reviews[start:end]

    return {
        "page": page,
        "page_size": page_size,
        "total_reviews": len(reviews),
        "total_pages": (len(reviews) + page_size - 1) // page_size,
        "data": selected_reviews
    }
