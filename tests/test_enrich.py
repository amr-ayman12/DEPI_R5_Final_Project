from types import SimpleNamespace

import pandas as pd
import pytest
import torch
from pyspark.sql import SparkSession

from jobs import udf_test
from jobs.enrich import with_sentiment
from jobs.retry_failed import publish, retryable


@pytest.fixture(scope="module")
def spark():
    session = SparkSession.builder.master("local[1]").appName("enrich-unit").getOrCreate()
    yield session
    session.stop()


def test_sentiment_confidence_and_ties(spark):
    rows = [
        (1, .8, .1, .1, None), (2, .1, .8, .1, None),
        (3, .1, .1, .8, None), (4, .5, .5, 0., None),
        (5, 0., .5, .5, None), (6, 1/3, 1/3, 1/3, None),
        (7, None, None, None, "empty_text"),
    ]
    df = spark.createDataFrame(rows, ["id", *udf_test.PROBABILITIES, "error"])
    scores = with_sentiment(df).orderBy("id").select("sentiment", "confidence").collect()
    assert [tuple(row) for row in scores] == [
        ("negative", .8), ("neutral", .8), ("positive", .8),
        ("negative", .5), ("neutral", .5), ("negative", 1/3), (None, None),
    ]


def test_blanks_do_not_load_model(monkeypatch):
    def unexpected_load():
        pytest.fail("Model loaded for blank input")

    monkeypatch.setattr(udf_test, "_load", unexpected_load)
    result = next(udf_test.score_batches(iter([pd.Series([None, "  \t", ""])])))
    assert result.error.tolist() == ["empty_text"] * 3
    assert result[udf_test.PROBABILITIES].isna().all().all()


def test_batch_fallback_preserves_order_and_caps_error(monkeypatch):
    calls = []

    def tokenizer(texts, **_):
        calls.append(texts)
        if "bad" in texts:
            raise ValueError("x" * 600 + "\ntraceback")
        return {"logits": torch.tensor(
            [[3., 0., 0.] if text == "long negative" else [0., 0., 3.] for text in texts]
        )}

    def model(**kwargs):
        return SimpleNamespace(**kwargs)

    monkeypatch.setattr(udf_test, "_load", lambda: (tokenizer, model, [0, 1, 2]))
    batch = pd.Series(["long negative", "bad", "ok", None])
    result = next(udf_test.score_batches(iter([batch])))
    assert calls == [["ok", "bad", "long negative"], ["ok"], ["bad"], ["long negative"]]
    assert result.loc[0, "prob_neg"] > .9 and result.loc[2, "prob_pos"] > .9
    assert result.loc[[1, 3], udf_test.PROBABILITIES].isna().all().all()
    assert result.error.tolist() == [None, ("ValueError: " + "x" * 600)[:500], None, "empty_text"]


def test_attempt_limit(spark):
    failures = spark.createDataFrame([(1,), (2,), (3,), (4,)], ["attempts"])
    assert [row.attempts for row in retryable(failures).orderBy("attempts").collect()] == [1, 2]


def test_publish_swaps_and_keeps_backup(tmp_path):
    staging = tmp_path / "stg"
    original = tmp_path / "a"
    replacement = tmp_path / "new_a"
    for directory in (staging, original, replacement):
        directory.mkdir()
    (original / "old.txt").write_text("old")
    (replacement / "new.txt").write_text("new")

    publish([(original, replacement)], staging)

    assert (original / "new.txt").read_text() == "new"
    assert not (original / "old.txt").exists()
    assert (staging / "new_a-backup" / "old.txt").read_text() == "old"


def test_publish_rolls_back_on_error(tmp_path):
    staging = tmp_path / "stg"
    original = tmp_path / "a"
    replacement = tmp_path / "new_a"
    second = tmp_path / "b"
    for directory in (staging, original, replacement, second):
        directory.mkdir()
    (original / "old.txt").write_text("old")
    (replacement / "new.txt").write_text("new")
    (second / "old.txt").write_text("second")

    with pytest.raises(OSError):
        publish([(original, replacement), (second, tmp_path / "missing")], staging)

    assert (original / "old.txt").read_text() == "old"
    assert not (original / "new.txt").exists()
    assert (replacement / "new.txt").read_text() == "new"
    assert (second / "old.txt").read_text() == "second"
