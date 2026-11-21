import json
from pathlib import Path
from datetime import datetime, timezone, timedelta

# Input and output files
INPUT_FILE = Path("reviews_sample_5000.jsonl")
OUTPUT_FILE = Path("reviews_prepared.jsonl")

prepared_reviews = []

# Read original sample
with INPUT_FILE.open("r", encoding="utf-8") as file:
    for index, line in enumerate(file):
        review = json.loads(line)

        # Add category
        review["category"] = "Magazine Subscriptions"

        # Generate review ID based on record position
        review_id = f"MS-{index + 1:06d}"

        review["source_record_id"] = review_id

        # Convert timestamp to review date
        review_datetime = datetime.fromtimestamp(
            review["timestamp"] / 1000,
            tz=timezone.utc
        )

        review["review_date"] = review_datetime.date().isoformat()

        # Synthetic update date for testing
        update_date = datetime(
            2026, 11, 1, tzinfo=timezone.utc
        ) + timedelta(days=index % 7)

        review["source_updated_at"] = update_date.isoformat()

        prepared_reviews.append(review)

# Save prepared data in a separate file
with OUTPUT_FILE.open("w", encoding="utf-8") as file:
    for review in prepared_reviews:
        file.write(json.dumps(review, ensure_ascii=False) + "\n")

print("Preparation completed!")
print("Total reviews:", len(prepared_reviews))
print("Output file:", OUTPUT_FILE)
print("Original file was not modified.")
