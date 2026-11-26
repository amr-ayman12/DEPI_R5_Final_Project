"""Run a small offline sentiment inference check with Spark."""
import os
from typing import Iterator

import pandas as pd
from pyspark.sql import SparkSession, functions as F, types as T

MODEL_PATH = os.environ.get("SENTIMENT_MODEL_PATH", "/models/roberta-sentiment")
PROBABILITIES = ["prob_neg", "prob_neu", "prob_pos"]
SCHEMA = T.StructType([
    *(T.StructField(name, T.DoubleType()) for name in PROBABILITIES),
    T.StructField("error", T.StringType()),
])
_cache = {}


def _load():
    if not _cache:
        os.environ["HF_HUB_OFFLINE"] = "1"
        import torch
        from transformers import AutoModelForSequenceClassification, AutoTokenizer

        torch.set_num_threads(int(os.getenv("ENRICH_TORCH_THREADS", "1")))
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
        values = texts.tolist()
        order = sorted(
            (i for i, value in enumerate(values) if isinstance(value, str) and value.strip()),
            key=lambda i: len(values[i]),
        )
        results = [[None, None, None, "empty_text"] for _ in values]
        if not order:
            yield pd.DataFrame(results, columns=[*PROBABILITIES, "error"])
            continue
        tokenizer, model, columns = _load()

        def predict(ids):
            if os.getenv("ENRICH_TEST_FORCE_FAIL") == "1" and any(
                "FORCE_FAIL" in values[i] for i in ids
            ):
                raise ValueError("forced inference failure")
            encoded = tokenizer(
                [values[i] for i in ids], padding=True, truncation=True,
                max_length=max_length, return_tensors="pt",
            )
            with torch.inference_mode():
                probabilities = torch.softmax(model(**encoded).logits, dim=-1)
            return probabilities[:, columns].tolist()

        batch_size = int(os.getenv("ENRICH_BATCH_SIZE", "16"))
        for start in range(0, len(order), batch_size):
            ids = order[start:start + batch_size]
            try:
                rows = predict(ids)
            except Exception:
                for i in ids:
                    try:
                        results[i] = [*predict([i])[0], None]
                    except Exception as exc:
                        message = str(exc).split("\n", 1)[0]
                        results[i] = [None, None, None, f"{type(exc).__name__}: {message}"[:500]]
            else:
                for i, row in zip(ids, rows):
                    results[i] = [*row, None]
        yield pd.DataFrame(results, columns=[*PROBABILITIES, "error"])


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
               .select("feedback_id", "text_clean", *(F.col(f"scores.{name}") for name in PROBABILITIES))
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
