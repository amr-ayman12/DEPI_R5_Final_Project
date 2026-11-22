# Text Processing & Silver Layer (Person 3)

Reads raw Bronze feedback records, validates and cleans review text, removes duplicates, and writes Parquet tables to the Silver layer partitioned by `ingest_date`.

## Files

| Path | What it does |
|---|---|
| `jobs/clean.py` | Main Spark job: Bronze Parquet -> validated & deduplicated Silver Parquet (`products`, `feedback_clean`, `feedback_rejected`) |
| `tests/test_clean.py` | Unit tests (`pytest`) covering text normalization, SHA-256 hashing, all 8 rejection rules, deduplication, and batch reconciliation |

## Processing Rules

1. **Product Dimension (`data/silver/products`)**:
   - Built from `meta_Magazine_Subscriptions.jsonl` (`product_id`, `product_title`, `category`, `store`, `average_rating`, `rating_number`, `price`).
2. **Validation (`data/silver/feedback_rejected`)**:
   - Each Bronze record is evaluated against 8 rules in strict priority order and rejected on the first broken rule:
     `malformed_record` -> `missing_id` -> `missing_product` -> `unknown_product` -> `empty_text` -> `bad_date` -> `future_date` -> `bad_rating`.
3. **Text Normalization**:
   - Unescapes HTML entities (`&amp;`, `&quot;`, etc.), strips HTML tags (`<br />`, etc.) and URLs (`http://`, `https://`, `www.`), applies Unicode `NFKC` normalization, removes zero-width/control characters, and collapses consecutive whitespace.
4. **Hashing & Deduplication (`data/silver/feedback_clean`)**:
   - `text_hash = sha256(lower(text_clean))`
   - `feedback_id = sha256(product_id | user_id | text_hash)`
   - Deduplicates on `feedback_id` (keeping the earliest review per key).
5. **Batch Reconciliation**:
   - Verifies `raw == clean + rejected + duplicates` for every batch before writing Parquet.

## Output

- `data/silver/products` (Parquet dimension table)
- `data/silver/feedback_clean` (Parquet, partitioned by `ingest_date`)
- `data/silver/feedback_rejected` (Parquet, partitioned by `ingest_date`)

## Running & Testing

1. **Run unit tests inside the Spark container:**
   ```bash
   docker compose exec spark-master bash -c 'SPARK_HOME=/opt/spark PYTHONPATH=/opt/project:/opt/spark/python:$(echo /opt/spark/python/lib/py4j-*.zip) python3 -m pytest /opt/project/tests/test_clean.py -v'