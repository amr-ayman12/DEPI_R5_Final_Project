
import csv
import json
from pathlib import Path

# Input file
INPUT_FILE = Path("source_data") / "csv_source.jsonl"

# Output folder
OUTPUT_DIR = Path("sample") / "data" / "csv"
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

# Read the CSV source reviews
with INPUT_FILE.open("r", encoding="utf-8") as file:
    reviews = [json.loads(line) for line in file]

# Split into files of 1000 reviews each
for i in range(0, len(reviews), 1000):

    batch = reviews[i:i + 1000]
    file_number = (i // 1000) + 1
    output_file = OUTPUT_DIR / f"reviews_part_{file_number}.csv"

    # Convert nested values (lists/dictionaries) to JSON strings
    fieldnames = list(batch[0].keys())

    with output_file.open("w", encoding="utf-8-sig", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=fieldnames)
        writer.writeheader()

        for review in batch:
            row = {
                key: json.dumps(value, ensure_ascii=False)
                if isinstance(value, (list, dict))
                else value
                for key, value in review.items()
            }
            writer.writerow(row)

    print(f"Created: {output_file} | Rows: {len(batch)}")

print("\nCSV preparation completed!")
print("Total reviews:", len(reviews))
