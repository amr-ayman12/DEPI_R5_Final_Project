"""Spark SQL aggregations + PostgreSQL loading (Person 5).

Reads Silver (feedback_clean, products, feedback_rejected) and Gold (feedback_enriched)
Parquet, joins them on feedback_id and uses Spark SQL to build:

  1. the star schema  dw.dim_product / dw.dim_date / dw.dim_category / dw.dim_sentiment /
     dw.fact_customer_feedback  (grain: one successfully scored review per row), and
  2. the summary marts mart.summary_* / mart.*_kpis / mart.kpi_overview.

Loading is idempotent: Spark writes staging tables (schema stg) over JDBC, then ONE
PostgreSQL transaction upserts the dimensions (natural keys are UNIQUE, so surrogate keys
stay stable), upserts the fact rows of the batch and deletes fact rows of that batch that
are no longer valid, and fully refreshes the marts. Rerunning a date changes nothing.

Date semantics: dim_date / summary_date use review_date (when the customer wrote the
review); summary_processing uses ingest_date (when the pipeline received it).

Run: spark-submit jobs/aggregate.py --date YYYY-MM-DD [--full-refresh]
"""
from __future__ import annotations

import argparse
import sys
from datetime import date
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from pyspark.sql import SparkSession  # noqa: E402

from common import config, db  # noqa: E402

FACT_COLUMNS = [
    "feedback_id", "product_key", "date_key", "category_key", "sentiment_key", "source",
    "source_record_id", "rating", "confidence", "prob_neg", "prob_neu", "prob_pos", "model_name",
    "processed_at", "batch_id", "ingest_date", "verified_purchase", "helpful_vote", "text_length",
    "review_title", "review_text",
]


def register_views(spark: SparkSession, silver_root: str, gold_root: str) -> None:
    spark.read.parquet(str(Path(silver_root) / "feedback_clean")).createOrReplaceTempView("silver_clean")
    spark.read.parquet(str(Path(silver_root) / "products")).createOrReplaceTempView("products")
    rej = Path(silver_root) / "feedback_rejected"
    if rej.exists() and any(rej.glob("ingest_date=*")):
        spark.read.parquet(str(rej)).createOrReplaceTempView("silver_rejected")
    else:
        spark.sql("SELECT CAST(NULL AS STRING) source_record_id, CAST(NULL AS STRING) reason, "
                  "CAST(NULL AS STRING) batch_id, CAST(NULL AS DATE) ingest_date WHERE 1=0").createOrReplaceTempView("silver_rejected")
    spark.read.parquet(str(Path(gold_root) / "feedback_enriched")).createOrReplaceTempView("gold_enriched")

    # Successfully scored reviews joined with their product (the analytical base table)
    spark.sql("""
        SELECT s.feedback_id, s.source, s.source_record_id, s.product_id,
               p.product_title, p.subcategory AS category, p.category AS parent_category,
               COALESCE(p.store, 'Unknown') AS store,
               s.review_date, s.rating, s.review_title, s.text_clean, s.verified_purchase,
               s.helpful_vote, s.batch_id, s.ingest_date,
               g.sentiment, g.confidence, g.prob_neg, g.prob_neu, g.prob_pos, g.model_name, g.processed_at
        FROM silver_clean s
        JOIN gold_enriched g ON g.feedback_id = s.feedback_id AND g.status = 'ok'
        JOIN products p      ON p.product_id = s.product_id
    """).cache().createOrReplaceTempView("scored")


# ------------------------------------------------------------------------- star schema
def build_dimensions(spark):
    slug = "trim(BOTH '-' FROM regexp_replace(lower({c}), '[^a-z0-9]+', '-'))"
    # one row per sub-category; if a sub-category appears under several main categories
    # (e.g. 'Professional & Educational Journals' under 'Books' for 1 product), keep the
    # main category used by most products.
    dim_category = spark.sql(f"""
        SELECT category_id, category_name, parent_category FROM (
            SELECT {slug.format(c='subcategory')} AS category_id, first(subcategory) AS category_name,
                   category AS parent_category,
                   row_number() OVER (PARTITION BY {slug.format(c='subcategory')} ORDER BY count(*) DESC, category) AS rn
            FROM products GROUP BY 1, category
        ) WHERE rn = 1
    """)
    dim_product = spark.sql("""
        SELECT product_id, product_title AS product_name, store AS brand, subcategory AS category_name,
               CAST(average_rating AS DECIMAL(3,2)) AS average_rating, rating_number,
               CAST(price AS DECIMAL(10,2)) AS price
        FROM products
    """)
    # contiguous calendar between the first and last review (good for Power BI time axes)
    dim_date = spark.sql("""
        WITH bounds AS (SELECT min(review_date) lo, max(review_date) hi FROM scored),
             days AS (SELECT explode(sequence(lo, hi, interval 1 day)) AS full_date FROM bounds WHERE lo IS NOT NULL)
        SELECT CAST(date_format(full_date, 'yyyyMMdd') AS INT) AS date_key, full_date,
               CAST(dayofmonth(full_date) AS SMALLINT) AS day, CAST(month(full_date) AS SMALLINT) AS month,
               date_format(full_date, 'MMMM') AS month_name, CAST(quarter(full_date) AS SMALLINT) AS quarter,
               CAST(year(full_date) AS SMALLINT) AS year,
               CAST(((dayofweek(full_date) + 5) % 7) + 1 AS SMALLINT) AS day_of_week,
               date_format(full_date, 'EEEE') AS day_name,
               dayofweek(full_date) IN (1, 7) AS is_weekend,
               date_format(full_date, 'yyyy-MM') AS year_month
        FROM days
    """)
    return dim_category, dim_product, dim_date


def build_fact_stage(spark, batch: str | None):
    where = f"WHERE batch_id = '{batch}'" if batch else ""
    slug = "trim(BOTH '-' FROM regexp_replace(lower(category), '[^a-z0-9]+', '-'))"
    return spark.sql(f"""
        SELECT feedback_id, product_id, CAST(date_format(review_date, 'yyyyMMdd') AS INT) AS date_key,
               {slug} AS category_id, sentiment, source, source_record_id, CAST(rating AS SMALLINT) AS rating,
               confidence, prob_neg, prob_neu, prob_pos, model_name, processed_at, batch_id, ingest_date,
               verified_purchase, helpful_vote, length(text_clean) AS text_length, review_title,
               text_clean AS review_text
        FROM scored {where}
    """)


# ------------------------------------------------------------------------- marts (Spark SQL)
def build_marts(spark) -> dict:
    marts = {}
    marts["summary_sentiment"] = spark.sql("""
        SELECT sentiment, count(*) AS reviews, count(*) / sum(count(*)) OVER () AS share,
               avg(confidence) AS avg_confidence, avg(rating) AS avg_rating
        FROM scored GROUP BY sentiment
    """)
    marts["summary_product"] = spark.sql("""
        SELECT product_id, first(product_title) AS product_title, first(category) AS category,
               first(store) AS store, sentiment, count(*) AS reviews,
               avg(rating) AS avg_rating, avg(confidence) AS avg_confidence
        FROM scored GROUP BY product_id, sentiment
    """)
    marts["summary_category"] = spark.sql("""
        SELECT category, sentiment, count(*) AS reviews,
               count(*) / sum(count(*)) OVER (PARTITION BY category) AS share,
               avg(rating) AS avg_rating, avg(confidence) AS avg_confidence
        FROM scored GROUP BY category, sentiment
    """)
    marts["summary_store"] = spark.sql("""
        SELECT store, sentiment, count(*) AS reviews,
               count(*) / sum(count(*)) OVER (PARTITION BY store) AS share, avg(rating) AS avg_rating
        FROM scored GROUP BY store, sentiment
    """)
    marts["summary_date"] = spark.sql("""
        SELECT CAST(date_trunc('MONTH', review_date) AS DATE) AS review_month, category, sentiment,
               count(*) AS reviews, avg(rating) AS avg_rating
        FROM scored GROUP BY 1, category, sentiment
    """)
    counts = """count(*) AS total_reviews,
               sum(CASE WHEN sentiment = 'negative' THEN 1 ELSE 0 END) AS negative_reviews,
               sum(CASE WHEN sentiment = 'neutral'  THEN 1 ELSE 0 END) AS neutral_reviews,
               sum(CASE WHEN sentiment = 'positive' THEN 1 ELSE 0 END) AS positive_reviews"""
    marts["product_kpis"] = spark.sql(f"""
        SELECT product_id, first(product_title) AS product_title, first(category) AS category, first(store) AS store,
               {counts}, sum(CASE WHEN sentiment = 'negative' THEN 1 ELSE 0 END) / count(*) AS negative_rate,
               avg(rating) AS avg_rating, avg(confidence) AS avg_confidence
        FROM scored GROUP BY product_id
    """)
    marts["category_kpis"] = spark.sql(f"""
        SELECT category, {counts},
               sum(CASE WHEN sentiment = 'negative' THEN 1 ELSE 0 END) / count(*) AS negative_rate,
               sum(CASE WHEN sentiment = 'positive' THEN 1 ELSE 0 END) / count(*) AS positive_rate,
               avg(rating) AS avg_rating, avg(confidence) AS avg_confidence
        FROM scored GROUP BY category
    """)
    marts["summary_processing"] = spark.sql("""
        WITH s AS (SELECT batch_id, first(ingest_date) AS ingest_date, count(*) AS silver_records FROM silver_clean GROUP BY batch_id),
             r AS (SELECT batch_id, count(*) AS rejected_records FROM silver_rejected GROUP BY batch_id),
             g AS (SELECT batch_id, sum(CASE WHEN status = 'ok' THEN 1 ELSE 0 END) AS scored_ok,
                          sum(CASE WHEN status = 'failed' THEN 1 ELSE 0 END) AS scored_failed
                   FROM gold_enriched GROUP BY batch_id)
        SELECT s.batch_id, s.ingest_date, s.silver_records, COALESCE(r.rejected_records, 0) AS rejected_records,
               COALESCE(g.scored_ok, 0) AS scored_ok, COALESCE(g.scored_failed, 0) AS scored_failed,
               COALESCE(g.scored_ok, 0) / s.silver_records AS success_rate
        FROM s LEFT JOIN r USING (batch_id) LEFT JOIN g USING (batch_id)
    """)
    marts["kpi_overview"] = spark.sql(f"""
        SELECT 1 AS id, {counts},
               sum(CASE WHEN sentiment = 'positive' THEN 1 ELSE 0 END) / count(*) AS positive_pct,
               sum(CASE WHEN sentiment = 'neutral'  THEN 1 ELSE 0 END) / count(*) AS neutral_pct,
               sum(CASE WHEN sentiment = 'negative' THEN 1 ELSE 0 END) / count(*) AS negative_pct,
               avg(rating) AS avg_rating, avg(confidence) AS avg_confidence,
               (SELECT count(*) FROM gold_enriched WHERE status = 'failed') AS failed_inference,
               current_timestamp() AS refreshed_at
        FROM scored
    """).withColumnRenamed("total_reviews", "total_reviews")
    return marts


# ------------------------------------------------------------------------- load (one transaction)
def load(spark, dims, fact_stage, marts: dict, batch: str | None) -> dict:
    dim_category, dim_product, dim_date = dims
    stage = {"stg.dim_category": dim_category, "stg.dim_product": dim_product,
             "stg.dim_date": dim_date, "stg.fact_feedback": fact_stage}
    stage.update({f"stg.mart_{name}": df for name, df in marts.items()})
    for table, df in stage.items():
        db.write_table(df, table, num_partitions=2)
        print(f"[LOAD] staged {table}")

    statements = [
        """INSERT INTO dw.dim_category (category_id, category_name, parent_category)
           SELECT category_id, category_name, parent_category FROM stg.dim_category
           ON CONFLICT (category_id) DO UPDATE SET category_name = EXCLUDED.category_name,
               parent_category = EXCLUDED.parent_category""",
        """INSERT INTO dw.dim_product (product_id, product_name, brand, category_name, average_rating, rating_number, price)
           SELECT product_id, product_name, brand, category_name, average_rating, rating_number, price FROM stg.dim_product
           ON CONFLICT (product_id) DO UPDATE SET product_name = EXCLUDED.product_name, brand = EXCLUDED.brand,
               category_name = EXCLUDED.category_name, average_rating = EXCLUDED.average_rating,
               rating_number = EXCLUDED.rating_number, price = EXCLUDED.price""",
        """INSERT INTO dw.dim_date (date_key, full_date, day, month, month_name, quarter, year, day_of_week, day_name, is_weekend, year_month)
           SELECT date_key, full_date, day, month, month_name, quarter, year, day_of_week, day_name, is_weekend, year_month
           FROM stg.dim_date ON CONFLICT (date_key) DO NOTHING""",
        f"""INSERT INTO dw.fact_customer_feedback ({', '.join(FACT_COLUMNS)}, loaded_at)
           SELECT s.feedback_id, p.product_key, s.date_key, c.category_key, ds.sentiment_key, s.source,
                  s.source_record_id, s.rating, s.confidence, s.prob_neg, s.prob_neu, s.prob_pos, s.model_name,
                  s.processed_at, s.batch_id, s.ingest_date, s.verified_purchase, s.helpful_vote, s.text_length,
                  s.review_title, s.review_text, now()
           FROM stg.fact_feedback s
           JOIN dw.dim_product p    ON p.product_id = s.product_id
           JOIN dw.dim_category c   ON c.category_id = s.category_id
           JOIN dw.dim_sentiment ds ON ds.sentiment_label = s.sentiment
           ON CONFLICT (feedback_id) DO UPDATE SET
             {', '.join(f'{c} = EXCLUDED.{c}' for c in FACT_COLUMNS if c != 'feedback_id')}, loaded_at = now()""",
        # rows of this batch (or of everything, on a full refresh) that are no longer valid scored records
        f"""DELETE FROM dw.fact_customer_feedback f
           WHERE {"f.batch_id = '" + batch + "' AND " if batch else ""}
                 NOT EXISTS (SELECT 1 FROM stg.fact_feedback s WHERE s.feedback_id = f.feedback_id)""",
    ]
    for name, df in marts.items():
        cols = ", ".join(df.columns)
        statements.append(f"DELETE FROM mart.{name}")
        statements.append(f"INSERT INTO mart.{name} ({cols}) SELECT {cols} FROM stg.mart_{name}")

    with db.connection(spark, autocommit=False) as conn:   # all-or-nothing
        results = {}
        for sql in statements:
            n = db.execute(conn, sql)
            results[sql.split()[0] + " " + sql.split()[2]] = n
        fact_total = int(db.query(conn, "SELECT count(*) FROM dw.fact_customer_feedback")[0][0])
    print(f"[LOAD] committed. fact_customer_feedback rows = {fact_total}")
    return {"fact_total": fact_total}


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True)
    parser.add_argument("--silver-root", default=config.SILVER_ROOT)
    parser.add_argument("--gold-root", default=config.GOLD_ROOT)
    parser.add_argument("--full-refresh", action="store_true",
                        help="reconcile the whole fact table instead of only this date's batch")
    parser.add_argument("--run-id", default=None)
    args = parser.parse_args()
    run_date = date.fromisoformat(args.date)
    batch = None if args.full_refresh else config.batch_id_for(run_date)

    from common.runlog import JobRun, default_run_id
    from common.spark_session import get_spark

    spark = get_spark(f"aggregate-{run_date}")
    try:
        with JobRun(spark, args.run_id or default_run_id("aggregate", run_date), "aggregate", run_date) as run:
            register_views(spark, args.silver_root, args.gold_root)
            scored_n = spark.table("scored").count()
            print(f"[AGG] scored records available: {scored_n}")
            if scored_n == 0:
                raise RuntimeError("No successfully scored records in Gold: nothing to aggregate")
            dims = build_dimensions(spark)
            fact_stage = build_fact_stage(spark, batch)
            marts = build_marts(spark)
            for name in ("summary_sentiment", "category_kpis"):
                marts[name].orderBy("reviews" if name == "summary_sentiment" else "total_reviews", ascending=False).show(20, truncate=40)
            stats = load(spark, dims, fact_stage, marts, batch)
            run.rows_in, run.rows_out = scored_n, stats["fact_total"]
            run.details.update(stats, mode="full_refresh" if batch is None else f"batch {batch}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
