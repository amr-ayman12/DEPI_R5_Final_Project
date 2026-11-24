"""Inspect the Silver feedback data written by the cleaning job."""
from pyspark.sql import SparkSession


def main():
    spark = SparkSession.builder.appName("peek_silver").getOrCreate()
    try:
        df = spark.read.parquet("/opt/project/data/silver/feedback_clean")
        df.printSchema()
        print("rows:", df.count())
        df.show(3, truncate=60)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
