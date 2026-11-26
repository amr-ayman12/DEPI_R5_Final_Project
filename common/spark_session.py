"""One way to build a SparkSession for every job.

The master and resources come from spark-submit (Airflow's SparkSubmitOperator or the
command line). Only settings every job needs are set here.
"""
from __future__ import annotations

from pyspark.sql import SparkSession


def get_spark(app_name: str, extra_conf: dict | None = None) -> SparkSession:
    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .config("spark.sql.shuffle.partitions", "8")
        # executors (root, Spark worker) and the driver (uid 50000, Airflow) share the lake
        # volume: make every directory/file Spark creates group/world writable.
        .config("spark.hadoop.fs.permissions.umask-mask", "000")
    )
    for key, value in (extra_conf or {}).items():
        builder = builder.config(key, value)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
