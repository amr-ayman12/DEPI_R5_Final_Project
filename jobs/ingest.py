"""Ingestion job (Person 2): CSV (PySpark) + Mock REST API (HTTP) + source DB (JDBC)
-> bronze.feedback_raw (Parquet, partitioned by ingest_date).

Incremental by watermark. For every source the job reads only rows whose source timestamp
is inside the window (window_start, window_end]:
  - window_end   = end of the run date (23:59:59 UTC), the same for all sources
  - window_start = window_end of the last SUCCESSFUL run of an earlier run date for that
                   source, or 1970-01-01 when there is none yet
The watermark row is written only after the Parquet write and its read-back check passed,
so a failed run leaves the watermark untouched and a rerun of the same day reads the
same window again (the day's partition is replaced, so no duplicates).

Run: spark-submit jobs/ingest.py --date YYYY-MM-DD
"""
import argparse
import csv
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import date, datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))  # project root -> `common`

from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql.types import StringType, StructField, StructType  # noqa: E402

from common import config  # noqa: E402
from common.schemas import BRONZE_SCHEMA, VALID_SOURCES  # noqa: E402
from payload_builders import (  # noqa: E402
    payload_from_api_item,
    payload_from_csv_row,
    payload_from_db_raw_line,
)

# Kept for backwards compatibility with the team's code/tests
JDBC_URL = config.SOURCE_JDBC_URL
PG_USER = config.PG_USER
PG_PASSWORD = config.PG_PASSWORD
DEFAULT_API_URL = config.API_URL

SOURCES = ("csv", "jdbc", "api")
assert set(SOURCES) == set(VALID_SOURCES)
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)

# Column order of the prepared CSV files (data_prep/prepare_csv.py). Every value is text,
# exactly like csv.DictReader returns it; types are restored by payload_from_csv_row.
CSV_COLUMNS = [
    "rating", "title", "text", "images", "asin", "parent_asin", "user_id", "timestamp",
    "helpful_vote", "verified_purchase", "category", "source_record_id", "review_date",
    "source_updated_at",
]
CSV_SCHEMA = StructType([StructField(name, StringType(), True) for name in CSV_COLUMNS])


# ----------------------------------------------------------------------------- time window
def in_window(value, start, end):
    """True when the ISO timestamp text is after start and not after end."""
    return start < datetime.fromisoformat(value) <= end


# ----------------------------------------------------------------------------- watermark
def open_connection(spark, url=None):
    """Plain JDBC connection through the JVM Spark already runs (no psycopg2 needed)."""
    jvm = spark._sc._gateway.jvm
    props = jvm.java.util.Properties()
    props.setProperty("user", PG_USER)
    props.setProperty("password", PG_PASSWORD)
    return jvm.org.postgresql.Driver().connect(url or config.ANALYTICS_JDBC_URL, props)


def get_window_start(conn, source, run_date):
    """window_end of the latest successful run of an EARLIER run date, else 1970."""
    sql = (
        "SELECT to_char(window_end AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"+00:00\"') "
        "FROM ingest.watermark "
        "WHERE source = ? AND status = 'success' AND run_date < CAST(? AS date) "
        "ORDER BY run_date DESC LIMIT 1"
    )
    ps = conn.prepareStatement(sql)
    try:
        ps.setString(1, source)
        ps.setString(2, run_date.isoformat())
        rs = ps.executeQuery()
        value = rs.getString(1) if rs.next() else None
    finally:
        ps.close()
    return datetime.fromisoformat(value) if value else EPOCH


def record_watermark(conn, source, run_date, start, end, rows_read, status="success"):
    """One row per (source, run_date); a rerun of the same day updates the same row."""
    sql = (
        "INSERT INTO ingest.watermark "
        "(source, run_date, window_start, window_end, rows_read, status, updated_at) "
        "VALUES (?, CAST(? AS date), CAST(? AS timestamptz), CAST(? AS timestamptz), ?, ?, now()) "
        "ON CONFLICT (source, run_date) DO UPDATE SET "
        "window_start = EXCLUDED.window_start, window_end = EXCLUDED.window_end, "
        "rows_read = EXCLUDED.rows_read, status = EXCLUDED.status, updated_at = now()"
    )
    ps = conn.prepareStatement(sql)
    try:
        ps.setString(1, source)
        ps.setString(2, run_date.isoformat())
        ps.setString(3, start.isoformat())
        ps.setString(4, end.isoformat())
        ps.setInt(5, rows_read)
        ps.setString(6, status)
        ps.executeUpdate()
    finally:
        ps.close()


# ----------------------------------------------------------------------------- CSV
def read_csv_rows(csv_dir):
    """Pure-Python reader (kept for tests / debugging). The job uses read_csv_rows_spark."""
    rows = []
    for path in sorted(Path(csv_dir).glob("*.csv")):
        with path.open("r", encoding="utf-8-sig", newline="") as f:
            file_rows = list(csv.DictReader(f))
        print(f"Read {path.name}: {len(file_rows)} rows")
        rows.extend(file_rows)
    return rows


def read_csv_rows_spark(spark, csv_dir, window_start, window_end):
    """PySpark CSV reader with an explicit schema; the watermark filter runs in Spark."""
    files = sorted(str(p) for p in Path(csv_dir).glob("*.csv"))
    if not files:
        raise RuntimeError(f"No CSV files found in {csv_dir}")
    df = (
        spark.read.schema(CSV_SCHEMA)
        .option("header", "true")
        .option("multiLine", "true")      # review texts may contain new lines
        .option("escape", '"')            # csv.DictWriter doubles quotes
        .option("encoding", "UTF-8")
        .option("nullValue", "\u0000")    # keep empty fields as "" like csv.DictReader
        .option("mode", "FAILFAST")
        .csv(files)
        .withColumn("_file", F.input_file_name())
    )
    for name, count in sorted((Path(r["_file"]).name, r["count"]) for r in df.groupBy("_file").count().collect()):
        print(f"Read {name}: {count} rows")
    ts = F.to_timestamp("source_updated_at")
    filtered = df.where((ts > F.lit(window_start.isoformat()).cast("timestamp"))
                        & (ts <= F.lit(window_end.isoformat()).cast("timestamp")))
    rows = [r.asDict() for r in filtered.drop("_file").orderBy("source_record_id").collect()]
    # A row without a usable watermark column cannot be placed in a window -> hard error
    if rows and any(not r.get("source_updated_at") for r in rows):
        raise RuntimeError("CSV row without source_updated_at: cannot apply the watermark")
    return rows


def filter_csv_rows(rows, start, end):
    """Keep the rows whose source_updated_at is inside the window."""
    if rows and "source_updated_at" not in rows[0]:
        raise RuntimeError("CSV has no source_updated_at column: cannot apply the watermark")
    return [r for r in rows if in_window(r["source_updated_at"], start, end)]


def csv_to_bronze_rows(csv_rows, run_date, ingested_at, batch_id):
    """One bronze row per CSV row. Nothing is cleaned here."""
    bronze_rows = []
    for row in csv_rows:
        try:
            payload, raw_text = json.dumps(payload_from_csv_row(row), ensure_ascii=False), None
        except (ValueError, KeyError, TypeError, json.JSONDecodeError):
            # keep the record (cleaning rejects it as malformed) instead of losing it
            payload, raw_text = None, json.dumps(row, ensure_ascii=False)
        bronze_rows.append(("csv", row["source_record_id"], payload, raw_text, ingested_at, batch_id, run_date))
    return bronze_rows


# ----------------------------------------------------------------------------- DB (JDBC)
def read_db_rows(spark, window_start, window_end, url=None, num_partitions=1):
    """Read (review_id, raw_line) from source.reviews, loaded_at inside the window.

    The filter runs inside Postgres (bind-free literals are ISO timestamps we generated).
    """
    query = (
        "SELECT review_id, raw_line FROM source.reviews "
        f"WHERE loaded_at > '{window_start}' AND loaded_at <= '{window_end}'"
    )
    df = (
        spark.read.format("jdbc")
        .option("url", url or JDBC_URL)
        .option("query", query)
        .option("user", PG_USER)
        .option("password", PG_PASSWORD)
        .option("driver", "org.postgresql.Driver")
        .option("fetchsize", "5000")
        .load()
        .orderBy("review_id")
    )
    rows = [(r["review_id"], r["raw_line"]) for r in df.collect()]
    print(f"Read source.reviews: {len(rows)} rows")
    return rows


def db_to_bronze_rows(db_rows, run_date, ingested_at, batch_id):
    """One bronze row per DB row. A line that is not valid JSON is kept in raw_text."""
    bronze_rows = []
    for review_id, raw_line in db_rows:
        try:
            payload = json.dumps(payload_from_db_raw_line(raw_line), ensure_ascii=False)
            raw_text = None
        except (json.JSONDecodeError, KeyError, TypeError):
            payload, raw_text = None, raw_line
        bronze_rows.append(("jdbc", review_id, payload, raw_text, ingested_at, batch_id, run_date))
    return bronze_rows


# ----------------------------------------------------------------------------- API
def get_json_with_retry(url, retries=3, timeout=10):
    """GET a URL and parse the JSON answer. Retries with a growing pause, then raises."""
    for attempt in range(1, retries + 1):
        try:
            with urllib.request.urlopen(url, timeout=timeout) as response:
                return json.loads(response.read().decode("utf-8"))
        except (urllib.error.URLError, TimeoutError, json.JSONDecodeError) as error:
            print(f"API call failed (attempt {attempt}/{retries}): {error}")
            if attempt == retries:
                raise  # the job fails, so Airflow can mark the task as failed
            time.sleep(2 ** attempt)


def read_api_items(api_url, page_size=100, updated_after=None, updated_before=None, retries=3):
    """Read every page of the mock API (optionally only items updated inside a window)."""
    items = []
    page = 1
    while True:
        params = {"page": page, "page_size": page_size}
        if updated_after:
            params["updated_after"] = updated_after
        if updated_before:
            params["updated_before"] = updated_before
        result = get_json_with_retry(f"{api_url}?{urllib.parse.urlencode(params)}", retries=retries)
        items.extend(result["data"])
        print(f"Fetched API page {page}/{result['total_pages']}: {len(result['data'])} items")
        if page >= result["total_pages"]:
            break
        page += 1
    return items


def api_to_bronze_rows(items, run_date, ingested_at, batch_id):
    """One bronze row per API item. Nothing is cleaned here."""
    bronze_rows = []
    for item in items:
        try:
            payload, raw_text = json.dumps(payload_from_api_item(item), ensure_ascii=False), None
        except (KeyError, TypeError):
            payload, raw_text = None, json.dumps(item, ensure_ascii=False)
        bronze_rows.append(("api", item["source_record_id"], payload, raw_text, ingested_at, batch_id, run_date))
    return bronze_rows


# ----------------------------------------------------------------------------- bronze write
def write_and_verify(spark, bronze_rows, run_date, bronze_path):
    """Write the day's partition, read it back and check counts, keys and schema."""
    bronze_df = spark.createDataFrame(bronze_rows, BRONZE_SCHEMA)

    total = bronze_df.count()
    distinct_keys = bronze_df.select("source", "source_record_id").distinct().count()
    print("Bronze rows:", total)
    print("Distinct (source, source_record_id):", distinct_keys)

    # Only the partition of this run date is replaced, so re-running the same day
    # gives the same files instead of duplicates.
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    bronze_df.coalesce(1).write.mode("overwrite").partitionBy("ingest_date").parquet(bronze_path)
    print("Wrote bronze Parquet to", bronze_path)

    written = spark.read.parquet(bronze_path).filter(f"ingest_date = '{run_date.isoformat()}'")
    written_count = written.count()
    print("Rows read back for this run date:", written_count, "| match:", written_count == total)
    written.groupBy("source").count().orderBy("source").show()

    expected_cols = sorted((f.name, f.dataType.simpleString()) for f in BRONZE_SCHEMA.fields)
    actual_cols = sorted((f.name, f.dataType.simpleString()) for f in written.schema.fields)
    print("Schema matches BRONZE_SCHEMA (names and types):", expected_cols == actual_cols)

    if written_count != total or expected_cols != actual_cols or distinct_keys != total:
        raise RuntimeError("Bronze check failed: see the numbers above")  # non-zero exit for Airflow
    return total


# ----------------------------------------------------------------------------- main
def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True, help="run date, YYYY-MM-DD")
    parser.add_argument("--csv-dir", default=config.CSV_DIR)
    parser.add_argument("--api-url", default=DEFAULT_API_URL)
    parser.add_argument("--api-page-size", type=int, default=int(os.environ.get("API_PAGE_SIZE", "500")))
    parser.add_argument("--bronze-path", default=config.BRONZE_PATH)
    parser.add_argument("--run-id", default=None)
    args = parser.parse_args()

    from common.runlog import JobRun, default_run_id
    from common.spark_session import get_spark

    run_date = date.fromisoformat(args.date)
    batch_id = config.batch_id_for(run_date)
    ingested_at = datetime.now(timezone.utc)
    window_end = datetime(run_date.year, run_date.month, run_date.day, 23, 59, 59, tzinfo=timezone.utc)
    run_id = args.run_id or default_run_id("ingest", run_date)

    spark = get_spark(f"ingest-{run_date}")
    conn = open_connection(spark)
    try:
        with JobRun(spark, run_id, "ingest", run_date) as run:
            starts = {source: get_window_start(conn, source, run_date) for source in SOURCES}

            csv_rows = read_csv_rows_spark(spark, args.csv_dir, starts["csv"], window_end)
            db_rows = read_db_rows(spark, starts["jdbc"].isoformat(), window_end.isoformat())
            api_items = read_api_items(args.api_url, page_size=args.api_page_size,
                                       updated_after=starts["api"].isoformat(),
                                       updated_before=window_end.isoformat())
            # The upper end of the window is also applied here (older API versions only filter "after")
            api_items = [i for i in api_items if in_window(i["source_updated_at"], starts["api"], window_end)]

            counts = {"csv": len(csv_rows), "jdbc": len(db_rows), "api": len(api_items)}
            for source in SOURCES:
                print(f"WATERMARK {source}: ({starts[source].isoformat()}, {window_end.isoformat()}] "
                      f"-> {counts[source]} rows")

            bronze_rows = []
            bronze_rows += csv_to_bronze_rows(csv_rows, run_date, ingested_at, batch_id)
            bronze_rows += db_to_bronze_rows(db_rows, run_date, ingested_at, batch_id)
            bronze_rows += api_to_bronze_rows(api_items, run_date, ingested_at, batch_id)

            if bronze_rows:
                write_and_verify(spark, bronze_rows, run_date, args.bronze_path)
            else:
                print("Bronze rows: 0 (nothing new in any source, no files written)")

            # Reached only when everything above succeeded
            for source in SOURCES:
                record_watermark(conn, source, run_date, starts[source], window_end, counts[source])
            print("WATERMARK recorded for", ", ".join(SOURCES))
            run.rows_in = sum(counts.values())
            run.rows_out = len(bronze_rows)
            run.details.update(per_source=counts, batch_id=batch_id)
    finally:
        conn.close()
        spark.stop()


if __name__ == "__main__":
    main()
