import json
import os
from pathlib import Path

import psycopg2
from psycopg2.extras import Json, execute_values

DB_SOURCE_FILE = Path("source_data") / "db_source.jsonl"
ORIGINAL_FILE = Path("Magazine_Subscriptions.jsonl")

# 1) نقرا الـ 1500 review
with DB_SOURCE_FILE.open(encoding="utf-8") as f:
    reviews = [json.loads(line) for line in f if line.strip()]


def line_number_of(review):
    """MS-003501 -> 3501"""
    return int(review["source_record_id"].split("-")[1])


# 2) نجيب السطر الأصلي (raw_line) من الملف الأصلي
needed = {line_number_of(r) for r in reviews}
last_needed = max(needed)
original_lines = {}
with ORIGINAL_FILE.open(encoding="utf-8") as f:
    for number, line in enumerate(f, start=1):
        if number in needed:
            original_lines[number] = line.rstrip("\r\n")
        if number >= last_needed:
            break

# 3) نجهز الصفوف بنفس ترتيب أعمدة الجدول
rows = []
for r in reviews:
    images = r.get("images")
    rows.append((
        r["source_record_id"],                    # review_id
        r.get("rating"),
        r.get("title"),
        r.get("text"),
        Json(images) if images is not None else None,
        r.get("asin"),
        r.get("parent_asin"),
        r.get("user_id"),
        r.get("timestamp"),                       # timestamp_ms
        r.get("helpful_vote"),
        r.get("verified_purchase"),
        original_lines[line_number_of(r)],        # raw_line
        r.get("source_updated_at"),               # loaded_at
    ))

INSERT_SQL = """
INSERT INTO source.reviews
    (review_id, rating, title, text, images, asin, parent_asin, user_id,
     timestamp_ms, helpful_vote, verified_purchase, raw_line, loaded_at)
VALUES %s
ON CONFLICT (review_id) DO NOTHING
"""

conn = psycopg2.connect(
    host=os.environ.get("PG_HOST", "localhost"),
    port=int(os.environ.get("PG_PORT", "5432")),
    dbname=os.environ.get("PG_DB", "feedback"),
    user=os.environ.get("PG_USER", "airflow"),
    password=os.environ.get("PG_PASSWORD", "airflow"),
)

try:
    with conn:  # بيعمل commit لو كله نجح، ويرجّع كل حاجة لو حصل error
        with conn.cursor() as cur:
            execute_values(cur, INSERT_SQL, rows)
            print("Rows sent to the database:", len(rows))

            cur.execute(
                "SELECT count(*), min(review_id), max(review_id), "
                "min(loaded_at), max(loaded_at) FROM source.reviews"
            )
            print("In source.reviews now:", cur.fetchone())
finally:
    conn.close()