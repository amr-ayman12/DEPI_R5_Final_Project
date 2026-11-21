"""Ingestion job (Person 2): CSV + DB (JDBC) + API -> bronze.feedback_raw (Parquet).

Incremental by watermark. For every source the job reads only rows whose source timestamp
is inside the window (window_start, window_end]:
  - window_end   = end of the run date (23:59:59 UTC), the same for all sources
  - window_start = window_end of the last SUCCESSFUL run of an earlier run date for that
                   source, or 1970-01-01 when there is none yet
The watermark row is written only after the Parquet write and its read-back check passed,
so a failed run leaves the watermark untouched and a rerun of the same day reads the
same window again (the day's partition is replaced, so no duplicates).
"""
import argparse
import csv
import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import date, datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.types import DateType, StringType, StructField, StructType, TimestampType

from payload_builders import (
    payload_from_api_item,
    payload_from_csv_row,
    payload_from_db_raw_line,
)

# Inside the Docker network Postgres is reachable as "postgres", not "localhost"
JDBC_URL = "jdbc:postgresql://postgres:5432/feedback"
PG_USER = os.environ.get("PG_USER", "airflow")
PG_PASSWORD = os.environ.get("PG_PASSWORD", "airflow")
# The mock API runs on the Windows host; from a container the host is "host.docker.internal"
DEFAULT_API_URL = "http://host.docker.internal:8000/reviews"

SOURCES = ("csv", "jdbc", "api")
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)

# Same columns as bronze.feedback_raw in the team's sql/schema.sql
BRONZE_SCHEMA = StructType([
    StructField("source", StringType(), False),
    StructField("source_record_id", StringType(), False),
    StructField("raw_payload", StringType(), True),   # JSON text of the original review
    StructField("raw_text", StringType(), True),      # only used for lines that are not valid JSON
    StructField("ingested_at", TimestampType(), False),
    StructField("batch_id", StringType(), False),
    StructField("ingest_date", DateType(), False),
])


# ----------------------------------------------------------------------------- time window
def in_window(value, start, end):
    """True when the ISO timestamp text is after start and not after end."""
    return start < datetime.fromisoformat(value) <= end


# ----------------------------------------------------------------------------- watermark
def open_connection(spark):
    """Plain JDBC connection through the JVM Spark already runs (no psycopg2 needed)."""
    jvm = spark._sc._gateway.jvm
    props = jvm.java.util.Properties()
    props.setProperty("user", PG_USER)
    props.setProperty("password", PG_PASSWORD)
    return jvm.org.postgresql.Driver().connect(JDBC_URL, props)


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


def record_watermark(conn, source, run_date, start, end, rows_read):
    """One row per (source, run_date); a rerun of the same day updates the same row."""
    sql = (
        "INSERT INTO ingest.watermark "
        "(source, run_date, window_start, window_end, rows_read, status, updated_at) "
        "VALUES (?, CAST(? AS date), CAST(? AS timestamptz), CAST(? AS timestamptz), ?, 'success', now()) "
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
        ps.executeUpdate()
    finally:
        ps.close()


# ----------------------------------------------------------------------------- CSV
def read_csv_rows(csv_dir):
    """Read every CSV file in the folder; all values come back as text."""
    rows = []
    for path in sorted(Path(csv_dir).glob("*.csv")):
        with path.open("r", encoding="utf-8-sig", newline="") as f:
            file_rows = list(csv.DictReader(f))
        print(f"Read {path.name}: {len(file_rows)} rows")
        rows.extend(file_rows)
    return rows


def filter_csv_rows(rows, start, end):
    """Keep the rows whose source_updated_at is inside the window."""
    if rows and "source_updated_at" not in rows[0]:
        raise RuntimeError("CSV has no source_updated_at column: cannot apply the watermark")
    return [r for r in rows if in_window(r["source_updated_at"], start, end)]


def csv_to_bronze_rows(csv_rows, run_date, ingested_at, batch_id):
    """One bronze row per CSV row. Nothing is cleaned here."""
    return [
        (
            "csv",
            row["source_record_id"],
            json.dumps(payload_from_csv_row(row), ensure_ascii=False),
            None,
            ingested_at,
            batch_id,
            run_date,
        )
        for row in csv_rows
    ]


# ----------------------------------------------------------------------------- DB (JDBC)
def read_db_rows(spark, window_start, window_end):
    """Read (review_id, raw_line) from source.reviews, loaded_at inside the window.

    The filter runs inside Postgres.
    """
    query = (
        "SELECT review_id, raw_line FROM source.reviews "
        f"WHERE loaded_at > '{window_start}' AND loaded_at <= '{window_end}'"
    )
    df = (
        spark.read.format("jdbc")
        .option("url", JDBC_URL)
        .option("query", query)
        .option("user", PG_USER)
        .option("password", PG_PASSWORD)
        .option("driver", "org.postgresql.Driver")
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
        except json.JSONDecodeError:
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


def read_api_items(api_url, page_size=100, updated_after=None):
    """Read every page of the mock API (optionally only items updated after a time)."""
    items = []
    page = 1
    while True:
        params = {"page": page, "page_size": page_size}
        if updated_after:
            params["updated_after"] = updated_after
        result = get_json_with_retry(f"{api_url}?{urllib.parse.urlencode(params)}")
        items.extend(result["data"])
        print(f"Fetched API page {page}/{result['total_pages']}: {len(result['data'])} items")
        if page >= result["total_pages"]:
            break
        page += 1
    return items


def api_to_bronze_rows(items, run_date, ingested_at, batch_id):
    """One bronze row per API item. Nothing is cleaned here."""
    return [
        (
            "api",
            item["source_record_id"],
            json.dumps(payload_from_api_item(item), ensure_ascii=False),
            None,
            ingested_at,
            batch_id,
            run_date,
        )
        for item in items
    ]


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
    bronze_df.write.mode("overwrite").partitionBy("ingest_date").parquet(bronze_path)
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


# ----------------------------------------------------------------------------- main
def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True, help="run date, YYYY-MM-DD")
    parser.add_argument("--csv-dir", default="/opt/project/sample/data/csv")
    parser.add_argument("--api-url", default=DEFAULT_API_URL)
    parser.add_argument("--bronze-path", default="/opt/project/data/bronze/feedback_raw")
    args = parser.parse_args()

    run_date = date.fromisoformat(args.date)
    batch_id = "b" + run_date.strftime("%Y%m%d")
    ingested_at = datetime.now(timezone.utc)
    window_end = datetime(run_date.year, run_date.month, run_date.day, 23, 59, 59, tzinfo=timezone.utc)

    spark = SparkSession.builder.appName("ingest").getOrCreate()
    conn = open_connection(spark)
    try:
        starts = {source: get_window_start(conn, source, run_date) for source in SOURCES}

        csv_rows = filter_csv_rows(read_csv_rows(args.csv_dir), starts["csv"], window_end)
        db_rows = read_db_rows(spark, starts["jdbc"].isoformat(), window_end.isoformat())
        api_items = read_api_items(args.api_url, updated_after=starts["api"].isoformat())
        # The API can only filter "after", so the upper end of the window is applied here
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
    finally:
        conn.close()
        spark.stop()


if __name__ == "__main__":
    main()
