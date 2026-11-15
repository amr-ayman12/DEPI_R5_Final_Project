"""Smoke test: verifies Spark cluster, Python version match, pandas_udf and the shared volume.

Run:
  docker compose exec airflow-scheduler spark-submit \
      --master spark://spark-master:7077 /opt/project/jobs/smoke_test.py
"""
import sys

import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql.functions import pandas_udf


def main():
    spark = SparkSession.builder.appName("smoke_test").getOrCreate()

    @pandas_udf("string")
    def shout(s: pd.Series) -> pd.Series:
        return s.str.upper()

    df = spark.createDataFrame([("good",), ("bad",), ("ok",)], ["text"])
    out = df.withColumn("loud", shout("text"))
    out.show()

    # write + read Parquet on the shared volume
    path = "/opt/project/data/smoke_test_parquet"
    out.write.mode("overwrite").parquet(path)
    assert spark.read.parquet(path).count() == 3

    print(f"OK - driver python {sys.version.split()[0]}, spark {spark.version}")
    spark.stop()


if __name__ == "__main__":
    main()
