"""Optional LLM extension (Person 6): structured fields from negative reviews.

LangChain + Pydantic + a small local model served by Ollama (no paid API). For negative,
successfully scored reviews of the batch it extracts:
    product, issue_type, complaint, requested_action
The output is validated by a Pydantic model; unknown/absent information must be null.
A `product` value that does not occur in the review text or the catalog title is
discarded (set to null) so the model cannot invent product names.

Results: gold/llm_extraction (Parquet, partitioned by batch_id) + mart.llm_extraction.
Not part of the core path: the DAG only runs it when the run parameter run_llm = true.

Run: spark-submit jobs/llm_extract.py --date YYYY-MM-DD [--limit 50]
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Literal, Optional

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from pydantic import BaseModel, Field, ValidationError  # noqa: E402

from common import config  # noqa: E402

IssueType = Literal["delivery", "billing", "subscription", "content_quality", "print_quality",
                    "customer_service", "digital_access", "other"]
Action = Literal["refund", "replacement", "cancel_subscription", "fix_delivery", "information", "none"]


class Extraction(BaseModel):
    product: Optional[str] = Field(None, description="Magazine/product named in the review, else null")
    issue_type: Optional[IssueType] = Field(None, description="Main problem category")
    complaint: Optional[str] = Field(None, description="One short sentence summarising the complaint, else null")
    requested_action: Optional[Action] = Field(None, description="What the customer asks for; 'none' if nothing")


PROMPT = """You extract structured data from ONE customer review of a magazine subscription.
Return only facts stated in the review. If a field is not mentioned, use null.
Do not guess a product name: only copy a name that appears in the review.
issue_type must be one of: delivery, billing, subscription, content_quality, print_quality,
customer_service, digital_access, other.
requested_action must be one of: refund, replacement, cancel_subscription, fix_delivery, information, none.

Review title: {title}
Review text: {text}"""


def sanitize(result: Extraction, text: str, title: str, catalog_title: str) -> Extraction:
    haystack = f"{text} {title} {catalog_title}".lower()
    if result.product and result.product.strip().lower() not in haystack:
        result.product = None                      # not supported by the review -> drop
    if result.complaint is not None and not result.complaint.strip():
        result.complaint = None
    return result


def build_chain():
    from langchain_ollama import ChatOllama

    llm = ChatOllama(model=config.OLLAMA_MODEL, base_url=config.OLLAMA_URL, temperature=0, num_predict=200)
    return llm.with_structured_output(Extraction, method="json_schema")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True)
    parser.add_argument("--limit", type=int, default=50, help="max negative reviews per batch")
    parser.add_argument("--run-id", default=None)
    args = parser.parse_args()
    run_date = date.fromisoformat(args.date)
    batch = config.batch_id_for(run_date)

    from pyspark.sql import functions as F

    from common import db
    from common.runlog import JobRun, default_run_id
    from common.schemas import LLM_EXTRACTION_SCHEMA
    from common.spark_session import get_spark

    spark = get_spark(f"llm-extract-{run_date}")
    try:
        with JobRun(spark, args.run_id or default_run_id("llm", run_date), "llm_extract", run_date) as run:
            gold = spark.read.parquet(config.GOLD_ENRICHED_PATH).filter(
                (F.col("batch_id") == batch) & (F.col("status") == "ok") & (F.col("sentiment") == "negative"))
            silver = spark.read.parquet(config.SILVER_CLEAN_PATH).filter(F.col("batch_id") == batch)
            products = spark.read.parquet(config.SILVER_PRODUCTS_PATH).select("product_id", "product_title")
            rows = (gold.join(silver, "feedback_id").join(products, "product_id", "left")
                    .orderBy(F.col("confidence").desc())
                    .select("feedback_id", "review_title", "text_clean", "product_title")
                    .limit(args.limit).collect())
            print(f"[LLM] {len(rows)} negative reviews to extract with {config.OLLAMA_MODEL}")
            chain = build_chain()
            out, failures = [], 0
            t0 = time.time()
            for r in rows:
                now = datetime.now(timezone.utc)
                try:
                    raw = chain.invoke(PROMPT.format(title=r["review_title"] or "", text=r["text_clean"][:2000]))
                    result = raw if isinstance(raw, Extraction) else Extraction.model_validate(raw)
                    result = sanitize(result, r["text_clean"], r["review_title"] or "", r["product_title"] or "")
                    out.append((r["feedback_id"], result.product, result.issue_type, result.complaint,
                                result.requested_action, config.OLLAMA_MODEL, now, "ok"))
                except (ValidationError, ValueError, json.JSONDecodeError) as exc:
                    failures += 1
                    print(f"[LLM] invalid output for {r['feedback_id'][:12]}: {str(exc)[:160]}")
                    out.append((r["feedback_id"], None, None, None, None, config.OLLAMA_MODEL, now, "invalid_output"))
            if rows and failures == len(rows):
                raise RuntimeError("LLM returned no valid structured output")
            df = spark.createDataFrame(out, LLM_EXTRACTION_SCHEMA).withColumn("batch_id", F.lit(batch))
            df.coalesce(1).write.mode("overwrite").partitionBy("batch_id").parquet(config.GOLD_LLM_PATH)
            db.write_table(df, "stg.llm_extraction", num_partitions=1)
            with db.connection(spark, autocommit=False) as conn:
                db.execute(conn, "DELETE FROM mart.llm_extraction WHERE batch_id = ?", (batch,))
                db.execute(conn, """INSERT INTO mart.llm_extraction
                    (feedback_id, product, issue_type, complaint, requested_action, llm_model, extracted_at, status, batch_id)
                    SELECT feedback_id, product, issue_type, complaint, requested_action, llm_model, extracted_at, status, batch_id
                    FROM stg.llm_extraction""")
            df.groupBy("issue_type").count().show()
            run.rows_in, run.rows_out = len(rows), len(rows) - failures
            run.details.update(invalid=failures, model=config.OLLAMA_MODEL,
                               sec_per_review=round((time.time() - t0) / max(1, len(rows)), 2))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
