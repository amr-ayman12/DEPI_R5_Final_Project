"""Run a small offline sentiment inference check with Spark."""
import os
from typing import Iterator

import pandas as pd
from pyspark.sql import SparkSession, functions as F, types as T

MODEL_PATH = "/opt/project/models/roberta-sentiment"
PROBABILITIES = ["prob_neg", "prob_neu", "prob_pos"]
SCHEMA = T.StructType([T.StructField(name, T.DoubleType()) for name in PROBABILITIES])
_cache = {}


def _load():
    if not _cache:
        os.environ["HF_HUB_OFFLINE"] = "1"
        import torch
        from transformers import AutoModelForSequenceClassification, AutoTokenizer

        torch.set_num_threads(1)
        tokenizer = AutoTokenizer.from_pretrained(MODEL_PATH, local_files_only=True)
        model = AutoModelForSequenceClassification.from_pretrained(
            MODEL_PATH, local_files_only=True
        ).eval()
        indices = {str(label).lower(): int(i) for i, label in model.config.id2label.items()}
        columns = [indices[label] for label in ("negative", "neutral", "positive")]
        _cache.update(tokenizer=tokenizer, model=model, columns=columns)
        print("MODEL LOADED in pid", os.getpid(), flush=True)
    return _cache["tokenizer"], _cache["model"], _cache["columns"]


def score_batches(batches: Iterator[pd.Series]) -> Iterator[pd.DataFrame]:
    # Import by module name so reused workers keep the same cache across tasks.
    from jobs.udf_test import _load
    import torch

    max_length = int(os.getenv("ENRICH_MAX_LENGTH", "128"))
    if not 1 <= max_length <= 512:
        raise ValueError("ENRICH_MAX_LENGTH must be between 1 and 512")
    for texts in batches:
        tokenizer, model, columns = _load()
        values = texts.fillna("").tolist()
        order = sorted(range(len(values)), key=lambda i: len(values[i]))
        results = [None] * len(values)
        for start in range(0, len(order), 8):
            ids = order[start:start + 8]
            encoded = tokenizer(
                [values[i] for i in ids], padding=True, truncation=True,
                max_length=max_length, return_tensors="pt",
            )
            with torch.inference_mode():
                probabilities = torch.softmax(model(**encoded).logits, dim=-1)
            for i, row in zip(ids, probabilities[:, columns].tolist()):
                results[i] = row
        yield pd.DataFrame(results, columns=PROBABILITIES)


def main():
    spark = (SparkSession.builder.appName("sentiment-udf-test")
             .config("spark.python.worker.reuse", "true")
             .config("spark.sql.execution.arrow.maxRecordsPerBatch", "500")
             .getOrCreate())
    try:
        spark.sparkContext.setLogLevel("WARN")
        examples = [
            ("a1", "Great magazine!"),
            ("a2", "Never arrived, terrible service."),
            ("a3", "It is a magazine about cooking."),
        ]
        df = spark.createDataFrame(
            spark.sparkContext.parallelize(examples, 3), ["feedback_id", "text_clean"]
        )
        score = F.pandas_udf(score_batches, SCHEMA)
        out = (df.withColumn("scores", score("text_clean"))
               .select("feedback_id", "text_clean", "scores.*")
               .withColumn("confidence", F.greatest(*PROBABILITIES))
               .withColumn("sentiment",
                           F.when(F.col("confidence") == F.col("prob_neg"), "negative")
                           .when(F.col("confidence") == F.col("prob_neu"), "neutral")
                           .otherwise("positive")))
        rows = out.collect()
        assert len(rows) == 3
        assert all(abs(sum(row[c] for c in PROBABILITIES) - 1) < 1e-6 for row in rows)
        assert next(row for row in rows if row.feedback_id == "a1").sentiment == "positive"
        spark.createDataFrame(rows, out.schema).orderBy("feedback_id").show(truncate=False)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
