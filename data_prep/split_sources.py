
import json
from pathlib import Path

# Input file
INPUT_FILE = Path("reviews_prepared.jsonl")

# Output folder
OUTPUT_DIR = Path("source_data")
OUTPUT_DIR.mkdir(exist_ok=True)

# Read all reviews
with INPUT_FILE.open("r", encoding="utf-8") as file:
    reviews = [json.loads(line) for line in file]

# Split the 5000 reviews into three sources
csv_reviews = reviews[:2000]
api_reviews = reviews[2000:3500]
db_reviews = reviews[3500:5000]


def save_jsonl(data, filename):
    output_file = OUTPUT_DIR / filename

    with output_file.open("w", encoding="utf-8") as file:
        for review in data:
            file.write(json.dumps(review, ensure_ascii=False) + "\n")

    print(f"Created {filename}: {len(data)} reviews")


save_jsonl(csv_reviews, "csv_source.jsonl")
save_jsonl(api_reviews, "api_source.jsonl")
save_jsonl(db_reviews, "db_source.jsonl")

print("\nSource splitting completed!")
print("Total reviews:", len(csv_reviews) + len(api_reviews) + len(db_reviews))
