"""PostgreSQL access from Spark jobs.

Uses the PostgreSQL JDBC driver already loaded in the Spark JVM, so the same code works in
the Airflow container (SparkSubmitOperator driver) and in the Spark containers, without
psycopg2. Bulk data goes through Spark's JDBC writer; small statements (DDL, upserts,
watermarks, DQ rows) go through a plain JDBC connection with bind parameters.
"""
from __future__ import annotations

from contextlib import contextmanager
from typing import Any, Iterable, Sequence

from common import config


def connect(spark, url: str | None = None):
    jvm = spark._sc._gateway.jvm
    props = jvm.java.util.Properties()
    props.setProperty("user", config.PG_USER)
    props.setProperty("password", config.PG_PASSWORD)
    conn = jvm.org.postgresql.Driver().connect(url or config.ANALYTICS_JDBC_URL, props)
    if conn is None:
        raise RuntimeError(f"JDBC driver refused URL {url}")
    return conn


@contextmanager
def connection(spark, url: str | None = None, autocommit: bool = True):
    conn = connect(spark, url)
    conn.setAutoCommit(autocommit)
    try:
        yield conn
        if not autocommit:
            conn.commit()
    except Exception:
        if not autocommit:
            conn.rollback()
        raise
    finally:
        conn.close()


def _bind(ps, params: Sequence[Any]):
    for i, value in enumerate(params, start=1):
        if value is None:
            ps.setObject(i, None)
        elif isinstance(value, bool):
            ps.setBoolean(i, value)
        elif isinstance(value, int):
            ps.setLong(i, value)
        elif isinstance(value, float):
            ps.setDouble(i, value)
        else:
            ps.setString(i, str(value))


def execute(conn, sql: str, params: Sequence[Any] = ()) -> int:
    ps = conn.prepareStatement(sql)
    try:
        _bind(ps, params)
        return ps.executeUpdate()
    finally:
        ps.close()


def execute_many(conn, sql: str, rows: Iterable[Sequence[Any]]) -> int:
    ps = conn.prepareStatement(sql)
    n = 0
    try:
        for row in rows:
            _bind(ps, row)
            ps.addBatch()
            n += 1
        if n:
            ps.executeBatch()
        return n
    finally:
        ps.close()


def query(conn, sql: str, params: Sequence[Any] = ()) -> list[tuple]:
    ps = conn.prepareStatement(sql)
    try:
        _bind(ps, params)
        rs = ps.executeQuery()
        meta = rs.getMetaData()
        ncols = meta.getColumnCount()
        rows = []
        while rs.next():
            rows.append(tuple(rs.getString(i) for i in range(1, ncols + 1)))
        return rows
    finally:
        ps.close()


def run_script(conn, script: str) -> None:
    """Run a multi-statement SQL script (statements separated by ';' at line end)."""
    st = conn.createStatement()
    try:
        st.execute(script)
    finally:
        st.close()


def write_table(df, table: str, url: str | None = None, mode: str = "overwrite", num_partitions: int = 4):
    """Bulk write a DataFrame with Spark JDBC (used for staging tables)."""
    (
        df.repartition(num_partitions)
        .write.format("jdbc")
        .option("url", url or config.ANALYTICS_JDBC_URL)
        .option("dbtable", table)
        .option("user", config.PG_USER)
        .option("password", config.PG_PASSWORD)
        .option("driver", "org.postgresql.Driver")
        .option("batchsize", "5000")
        .option("truncate", "true")          # keep the staging table definition on overwrite
        .option("stringtype", "unspecified")  # let Postgres cast text -> jsonb/date where needed
        .mode(mode)
        .save()
    )


def read_query(spark, sql: str, url: str | None = None):
    return (
        spark.read.format("jdbc")
        .option("url", url or config.ANALYTICS_JDBC_URL)
        .option("query", sql)
        .option("user", config.PG_USER)
        .option("password", config.PG_PASSWORD)
        .option("driver", "org.postgresql.Driver")
        .load()
    )
