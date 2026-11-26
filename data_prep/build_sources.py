"""Split the Amazon Reviews 2023 Magazine_Subscriptions file into the three source systems.

Generalises the team's three scripts (prepare_data.py -> split_sources.py -> prepare_csv.py)
into one deterministic command, with the SAME rules:
  * source_record_id = 'MS-' + original line number (6 digits)
  * category = 'Magazine Subscriptions', review_date from the epoch-ms timestamp (UTC)
  * source_updated_at = 2026-11-01 + (line_index % 7) days  (synthetic, drives the watermark)
  * contiguous split 40% CSV / 30% API / 30% DB  (sample: 2,000 / 1,500 / 1,500)
  * CSV files of --csv-rows rows, utf-8-sig, nested values JSON-encoded

A line that is not valid JSON cannot be represented in CSV or the API, so it is always
assigned to the DB source, which stores the original line in source.reviews.raw_line.

    python data_prep/build_sources.py --limit 5000 --out data/sources/sample   # = committed files
    python data_prep/build_sources.py --limit 0    --out data/sources/full     # all 71,497 lines
"""
from __future__ import annotations

import argparse
import csv
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
RAW = ROOT / "data" / "raw" / "Magazine_Subscriptions.jsonl"
BASE_UPDATE = datetime(2026, 11, 1, tzinfo=timezone.utc)


def prepare(review: dict, index: int) -> dict:
    review["category"] = "Magazine Subscriptions"
    review["source_record_id"] = f"MS-{index + 1:06d}"
    review["review_date"] = datetime.fromtimestamp(review["timestamp"] / 1000, tz=timezone.utc).date().isoformat()
    review["source_updated_at"] = (BASE_UPDATE + timedelta(days=index % 7)).isoformat()
    return review


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--raw", type=Path, default=RAW)
    ap.add_argument("--limit", type=int, default=5000, help="number of lines to use (0 = all)")
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--csv-rows", type=int, default=1000, help="rows per CSV file")
    args = ap.parse_args()

    lines = []
    with args.raw.open("r", encoding="utf-8") as f:
        for i, line in enumerate(f):
            if args.limit and i >= args.limit:
                break
            lines.append(line.rstrip("\r\n"))
    n = len(lines)
    csv_end, api_end = int(n * 0.4), int(n * 0.7)

    csv_reviews, api_reviews, db_reviews, malformed = [], [], [], 0
    for index, line in enumerate(lines):
        try:
            review = prepare(json.loads(line), index)
        except json.JSONDecodeError:
            malformed += 1
            db_reviews.append({"source_record_id": f"MS-{index + 1:06d}", "malformed": True,
                               "source_updated_at": (BASE_UPDATE + timedelta(days=index % 7)).isoformat()})
            continue
        (csv_reviews if index < csv_end else api_reviews if index < api_end else db_reviews).append(review)

    args.out.mkdir(parents=True, exist_ok=True)
    for name, data in (("api_source.jsonl", api_reviews), ("db_source.jsonl", db_reviews)):
        with (args.out / name).open("w", encoding="utf-8", newline="\n") as f:
            for review in data:
                f.write(json.dumps(review, ensure_ascii=False) + "\n")
    csv_dir = args.out / "csv"
    csv_dir.mkdir(exist_ok=True)
    for old in csv_dir.glob("reviews_part_*.csv"):
        old.unlink()
    for i in range(0, len(csv_reviews), args.csv_rows):
        batch = csv_reviews[i:i + args.csv_rows]
        with (csv_dir / f"reviews_part_{i // args.csv_rows + 1}.csv").open("w", encoding="utf-8-sig", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=list(batch[0].keys()))
            writer.writeheader()
            for review in batch:
                writer.writerow({k: json.dumps(v, ensure_ascii=False) if isinstance(v, (list, dict)) else v
                                 for k, v in review.items()})
    summary = {"lines": n, "csv": len(csv_reviews), "api": len(api_reviews), "db": len(db_reviews),
               "malformed_lines_in_db": malformed, "out": str(args.out)}
    (args.out / "split_summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print(json.dumps(summary))


if __name__ == "__main__":
    main()
