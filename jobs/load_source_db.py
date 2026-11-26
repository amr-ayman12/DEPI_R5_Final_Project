"""Load the DB partition of the dataset into the source system (source_db.source.reviews).

Generalised from the team's original loader (same columns, raw_line from the original
JSONL file, loaded_at = source_updated_at so the JDBC watermark works). Idempotent:
ON CONFLICT (review_id) DO UPDATE. --replace empties the table first (switching profiles).

    python jobs/load_source_db.py --db-file source_data/db_source.jsonl
"""
import argparse
import json
import os
from pathlib import Path

import psycopg2
from psycopg2.extras import Json, execute_values

ROOT = Path(__file__).resolve().parent.parent


def line_number_of(review):
    """MS-003501 -> 3501"""
    return int(review["source_record_id"].split("-")[1])


def build_rows(reviews, original_lines):
    rows = []
    for r in reviews:
        images = r.get("images")
        rows.append((
            r["source_record_id"], r.get("rating"), r.get("title"), r.get("text"),
            Json(images) if images is not None else None,
            r.get("asin"), r.get("parent_asin"), r.get("user_id"), r.get("timestamp"),
            r.get("helpful_vote"), r.get("verified_purchase"),
            original_lines[line_number_of(r)],          # raw_line (exact original text)
            r.get("source_updated_at"),                  # loaded_at
        ))
    return rows


INSERT_SQL = """
INSERT INTO source.reviews
    (review_id, rating, title, text, images, asin, parent_asin, user_id,
     timestamp_ms, helpful_vote, verified_purchase, raw_line, loaded_at)
VALUES %s
ON CONFLICT (review_id) DO UPDATE SET
    rating = EXCLUDED.rating, title = EXCLUDED.title, text = EXCLUDED.text, images = EXCLUDED.images,
    asin = EXCLUDED.asin, parent_asin = EXCLUDED.parent_asin, user_id = EXCLUDED.user_id,
    timestamp_ms = EXCLUDED.timestamp_ms, helpful_vote = EXCLUDED.helpful_vote,
    verified_purchase = EXCLUDED.verified_purchase, raw_line = EXCLUDED.raw_line, loaded_at = EXCLUDED.loaded_at
"""


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--db-file", type=Path, default=ROOT / "source_data" / "db_source.jsonl")
    ap.add_argument("--original", type=Path, default=ROOT / "data" / "raw" / "Magazine_Subscriptions.jsonl")
    ap.add_argument("--replace", action="store_true", help="delete existing rows first")
    args = ap.parse_args()

    with args.db_file.open(encoding="utf-8") as f:
        reviews = [json.loads(line) for line in f if line.strip()]
    needed = {line_number_of(r) for r in reviews}
    original_lines = {}
    with args.original.open(encoding="utf-8") as f:
        for number, line in enumerate(f, start=1):
            if number in needed:
                original_lines[number] = line.rstrip("\r\n")
            if number >= max(needed):
                break

    conn = psycopg2.connect(
        host=os.environ.get("PG_HOST", "localhost"), port=int(os.environ.get("PG_PORT", "5432")),
        dbname=os.environ.get("SOURCE_DB", "source_db"),
        user=os.environ.get("PG_USER", "airflow"), password=os.environ.get("PG_PASSWORD", "airflow"),
    )
    try:
        with conn, conn.cursor() as cur:   # one transaction
            if args.replace:
                cur.execute("DELETE FROM source.reviews")
            execute_values(cur, INSERT_SQL, build_rows(reviews, original_lines), page_size=2000)
            cur.execute("SELECT count(*), min(review_id), max(review_id), min(loaded_at), max(loaded_at) FROM source.reviews")
            print("Rows sent:", len(reviews), "| source.reviews now:", cur.fetchone())
    finally:
        conn.close()


if __name__ == "__main__":
    main()
