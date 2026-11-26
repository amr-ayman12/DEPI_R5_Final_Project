import os
"""Pre-download the sentiment model into the shared Docker volume."""
import argparse
from pathlib import Path

from transformers import AutoModelForSequenceClassification, AutoTokenizer

DEFAULT_MODEL = "cardiffnlp/twitter-roberta-base-sentiment-latest"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--model", default=DEFAULT_MODEL)
    parser.add_argument("--output", default=os.environ.get("SENTIMENT_MODEL_PATH", "/models/roberta-sentiment"))
    args = parser.parse_args()
    output = Path(args.output)
    output.mkdir(parents=True, exist_ok=True)
    AutoTokenizer.from_pretrained(args.model).save_pretrained(output)
    AutoModelForSequenceClassification.from_pretrained(args.model).save_pretrained(output)
    print(f"[INFO] Model saved at {output}")


if __name__ == "__main__":
    main()
