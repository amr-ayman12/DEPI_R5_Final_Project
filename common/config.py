"""Central configuration. Every value can be overridden with an environment variable.

Defaults are the paths/hosts used *inside* the Docker network (the repo is mounted at
/opt/project in every container). No real credentials live here: the defaults are the
local development values documented in .env.example.
"""
from __future__ import annotations

import os
from pathlib import Path


def _env(name: str, default: str) -> str:
    value = os.environ.get(name)
    return value if value not in (None, "") else default


PROJECT_ROOT = Path(_env("PROJECT_ROOT", "/opt/project"))
DATA_ROOT = Path(_env("DATA_ROOT", str(PROJECT_ROOT / "data")))

# ---------------------------------------------------------------- medallion layers (Parquet)
BRONZE_PATH = _env("BRONZE_PATH", str(DATA_ROOT / "bronze" / "feedback_raw"))
SILVER_ROOT = _env("SILVER_ROOT", str(DATA_ROOT / "silver"))
GOLD_ROOT = _env("GOLD_ROOT", str(DATA_ROOT / "gold"))
SILVER_CLEAN_PATH = str(Path(SILVER_ROOT) / "feedback_clean")
SILVER_REJECTED_PATH = str(Path(SILVER_ROOT) / "feedback_rejected")
SILVER_PRODUCTS_PATH = str(Path(SILVER_ROOT) / "products")
GOLD_ENRICHED_PATH = str(Path(GOLD_ROOT) / "feedback_enriched")
GOLD_FAILURES_PATH = str(Path(GOLD_ROOT) / "inference_failures")
GOLD_LLM_PATH = str(Path(GOLD_ROOT) / "llm_extraction")

# ---------------------------------------------------------------- the three sources
CSV_DIR = _env("CSV_DIR", str(PROJECT_ROOT / "sample" / "data" / "csv"))
API_URL = _env("API_URL", "http://mock-api:8000/reviews")
META_PATH = _env("META_PATH", str(PROJECT_ROOT / "data" / "raw" / "meta_Magazine_Subscriptions.jsonl"))

# ---------------------------------------------------------------- PostgreSQL
PG_HOST = _env("PG_HOST", "postgres")
PG_PORT = int(_env("PG_PORT", "5432"))
PG_USER = _env("PG_USER", _env("POSTGRES_USER", "airflow"))
PG_PASSWORD = _env("PG_PASSWORD", _env("POSTGRES_PASSWORD", "airflow"))
# Source system ("Customer Support Database") and analytical warehouse are separate databases.
SOURCE_DB = _env("SOURCE_DB", "source_db")
ANALYTICS_DB = _env("ANALYTICS_DB", "feedback")


def jdbc_url(database: str) -> str:
    return f"jdbc:postgresql://{PG_HOST}:{PG_PORT}/{database}"


SOURCE_JDBC_URL = _env("SOURCE_JDBC_URL", jdbc_url(SOURCE_DB))
ANALYTICS_JDBC_URL = _env("ANALYTICS_JDBC_URL", jdbc_url(ANALYTICS_DB))

# ---------------------------------------------------------------- AI model
SENTIMENT_MODEL_NAME = _env("SENTIMENT_MODEL_NAME", "cardiffnlp/twitter-roberta-base-sentiment-latest")
SENTIMENT_MODEL_PATH = _env("SENTIMENT_MODEL_PATH", "/models/roberta-sentiment")
# A run where more than this share of records fail inference is treated as a system failure.
ENRICH_MAX_FAILURE_RATE = float(_env("ENRICH_MAX_FAILURE_RATE", "0.5"))
MAX_INFERENCE_ATTEMPTS = int(_env("MAX_INFERENCE_ATTEMPTS", "3"))

# ---------------------------------------------------------------- optional LLM extension
OLLAMA_URL = _env("OLLAMA_URL", "http://ollama:11434")
OLLAMA_MODEL = _env("OLLAMA_MODEL", "qwen2.5:0.5b")


def batch_id_for(run_date) -> str:
    """b<YYYYMMDD>: the batch id every layer uses for one run date."""
    return "b" + run_date.strftime("%Y%m%d")
