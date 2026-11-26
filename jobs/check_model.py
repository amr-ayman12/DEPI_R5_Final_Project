"""Verify local sentiment inference without contacting Hugging Face."""
import os

os.environ["HF_HUB_OFFLINE"] = "1"

import torch
from transformers import AutoModelForSequenceClassification, AutoTokenizer

MODEL_PATH = os.environ.get("SENTIMENT_MODEL_PATH", "/models/roberta-sentiment")


def main():
    tokenizer = AutoTokenizer.from_pretrained(MODEL_PATH, local_files_only=True)
    model = AutoModelForSequenceClassification.from_pretrained(
        MODEL_PATH, local_files_only=True
    ).eval()
    labels = model.config.id2label
    assert labels == {0: "negative", 1: "neutral", 2: "positive"}, labels
    inputs = tokenizer(["Great magazine!"], return_tensors="pt")
    with torch.inference_mode():
        probabilities = torch.softmax(model(**inputs).logits, dim=-1)
    total = probabilities.sum().item()
    assert abs(total - 1.0) < 1e-6, total
    print("id2label:", labels)
    print("probabilities:", probabilities.tolist(), "sum:", total)


if __name__ == "__main__":
    main()
