"""Print row counts and a few rows of every lake dataset (used by scripts/inspect-lake.ps1)."""
from pyspark.sql import SparkSession

s = SparkSession.builder.master("local[2]").appName("lake-peek").getOrCreate()
s.sparkContext.setLogLevel("ERROR")
for name in ["bronze/feedback_raw", "silver/feedback_clean", "silver/feedback_rejected",
             "silver/products", "gold/feedback_enriched", "gold/inference_failures", "gold/llm_extraction"]:
    try:
        df = s.read.parquet("/opt/lake/" + name)
        print("=" * 30, name, df.count(), "rows")
        df.show(3, truncate=45)
    except Exception as e:  # noqa: BLE001
        print("=" * 30, name, "not available:", str(e)[:80])
s.stop()
