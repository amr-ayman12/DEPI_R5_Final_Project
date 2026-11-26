"""Airflow DAG (Person 1): AI-Enhanced Customer Feedback Pipeline.

check_sources -> ensure_database_schema -> ingest -> dq_bronze -> clean -> dq_silver
-> enrich -> retry_failed -> dq_gold -> load_warehouse -> dq_warehouse
                                  \\-> llm_gate -> llm_extract   (optional, never blocks the core)

Every Spark task is a SparkSubmitOperator (client mode: the driver runs in this Airflow
container, executors on the Spark standalone cluster) running the SAME script a person
can run by hand:  spark-submit jobs/<job>.py --date YYYY-MM-DD
The logical date ({{ ds }}) is the processing date, so reruns/backfills are idempotent.
"""
from __future__ import annotations

import json
import os
import urllib.request
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.models.param import Param
from airflow.operators.python import PythonOperator, ShortCircuitOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

PROJECT = Path(os.environ.get("PROJECT_ROOT", "/opt/project"))
JOBS = PROJECT / "jobs"

SPARK_CONF = {
    "spark.driver.host": "airflow-scheduler",          # executors connect back to the driver here
    "spark.driver.bindAddress": "0.0.0.0",
    "spark.executor.memory": os.environ.get("SPARK_EXECUTOR_MEMORY", "1g"),
    "spark.executor.cores": os.environ.get("SPARK_EXECUTOR_CORES", "4"),
    "spark.cores.max": os.environ.get("SPARK_EXECUTOR_CORES", "4"),
    "spark.executorEnv.PYTHONPATH": str(PROJECT),
    "spark.executorEnv.SENTIMENT_MODEL_PATH": os.environ.get("SENTIMENT_MODEL_PATH", "/models/roberta-sentiment"),
    "spark.executorEnv.HF_HUB_OFFLINE": "1",
    "spark.executorEnv.ENRICH_TORCH_THREADS": os.environ.get("ENRICH_TORCH_THREADS", "1"),
    "spark.executorEnv.ENRICH_BATCH_SIZE": os.environ.get("ENRICH_BATCH_SIZE", "16"),
    "spark.executorEnv.ENRICH_MAX_LENGTH": os.environ.get("ENRICH_MAX_LENGTH", "128"),
    "spark.python.worker.reuse": "true",
    "spark.sql.shuffle.partitions": "8",
    "spark.ui.showConsoleProgress": "false",
    "spark.hadoop.fs.permissions.umask-mask": "000",
}

default_args = {
    "owner": "feedback-team",
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
    "execution_timeout": timedelta(minutes=30),
}


def spark_task(task_id: str, script: str, extra_args: list[str] | None = None, **kwargs) -> SparkSubmitOperator:
    return SparkSubmitOperator(
        task_id=task_id,
        conn_id="spark_default",
        application=str(JOBS / script),
        name=f"feedback-{task_id}",
        application_args=["--date", "{{ ds }}", "--run-id", "{{ run_id }}", *(extra_args or [])],
        conf=SPARK_CONF,
        driver_memory=os.environ.get("SPARK_DRIVER_MEMORY", "1g"),
        verbose=False,
        **kwargs,
    )


# ------------------------------------------------------------------ python tasks
def check_sources(**_):
    """Fail fast (before Spark starts) when one of the three sources or the model is missing."""
    import psycopg2

    problems, report = [], {}
    csv_dir = Path(os.environ.get("CSV_DIR", PROJECT / "sample" / "data" / "csv"))
    csv_files = sorted(csv_dir.glob("*.csv"))
    report["csv_files"] = [f.name for f in csv_files]
    if not csv_files:
        problems.append(f"no CSV files in {csv_dir}")
    api = os.environ.get("API_URL", "http://mock-api:8000/reviews").rsplit("/reviews", 1)[0] + "/health"
    try:
        with urllib.request.urlopen(api, timeout=10) as r:
            report["api"] = json.loads(r.read())
    except Exception as exc:  # noqa: BLE001
        problems.append(f"mock API not healthy at {api}: {exc}")
    try:
        conn = psycopg2.connect(host=os.environ["PG_HOST"], port=int(os.environ.get("PG_PORT", 5432)),
                                dbname=os.environ.get("SOURCE_DB", "source_db"),
                                user=os.environ["PG_USER"], password=os.environ["PG_PASSWORD"])
        with conn, conn.cursor() as cur:
            cur.execute("SELECT count(*) FROM source.reviews")
            report["source_db_rows"] = cur.fetchone()[0]
        conn.close()
        if not report["source_db_rows"]:
            problems.append("source.reviews is empty (run scripts/setup.ps1)")
    except Exception as exc:  # noqa: BLE001
        problems.append(f"source database not reachable: {exc}")
    model = Path(os.environ.get("SENTIMENT_MODEL_PATH", "/models/roberta-sentiment"))
    report["model_files"] = sorted(p.name for p in model.glob("*")) if model.exists() else []
    if not (model / "config.json").exists():
        problems.append(f"sentiment model missing at {model} (run jobs/download_model.py)")
    print(json.dumps(report, indent=2, default=str))
    if problems:
        raise AirflowFailException("; ".join(problems))


def ensure_database_schema(**_):
    """Re-apply the idempotent DDL (safe on every run, needed after a schema upgrade)."""
    import psycopg2

    plan = {"source_db": ["01_source_db.sql"],
            "feedback": ["02_ingest_watermark.sql", "03_dq_and_marts.sql", "04_dw_star_schema.sql"]}
    for database, files in plan.items():
        conn = psycopg2.connect(host=os.environ["PG_HOST"], port=int(os.environ.get("PG_PORT", 5432)),
                                dbname=database, user=os.environ["PG_USER"], password=os.environ["PG_PASSWORD"])
        with conn, conn.cursor() as cur:
            for f in files:
                cur.execute((PROJECT / "sql" / f).read_text(encoding="utf-8"))
                print(f"applied {f} to {database}")
        conn.close()


with DAG(
    dag_id="feedback_etl",
    description="CSV + Mock API + Source DB -> Bronze -> Silver -> Hugging Face -> Gold -> PostgreSQL star schema",
    start_date=datetime(2026, 11, 1),
    schedule=None,          # manual only: run it whenever you want, as many times a day as you want

    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    params={"run_llm": Param(False, type="boolean", description="also run the optional LLM extraction")},
    tags=["feedback", "spark", "huggingface", "dq"],
    doc_md=__doc__,
) as dag:
    t_check = PythonOperator(task_id="check_sources", python_callable=check_sources, retries=2)
    t_schema = PythonOperator(task_id="ensure_database_schema", python_callable=ensure_database_schema)

    t_ingest = spark_task("ingest", "ingest.py")
    t_dq_bronze = spark_task("dq_bronze", "dq_checks.py", ["--stage", "bronze"], retries=0)
    t_clean = spark_task("clean", "clean.py")
    t_dq_silver = spark_task("dq_silver", "dq_checks.py", ["--stage", "silver"], retries=0)
    t_enrich = spark_task("enrich", "enrich.py", execution_timeout=timedelta(hours=3))
    t_retry = spark_task("retry_failed", "retry_failed.py", execution_timeout=timedelta(hours=1))
    t_dq_gold = spark_task("dq_gold", "dq_checks.py", ["--stage", "gold"], retries=0)
    t_load = spark_task("load_warehouse", "aggregate.py")
    t_dq_wh = spark_task("dq_warehouse", "dq_checks.py", ["--stage", "warehouse"], retries=0)

    t_llm_gate = ShortCircuitOperator(
        task_id="llm_gate",
        python_callable=lambda params, **_: bool(params.get("run_llm")),
        ignore_downstream_trigger_rules=False,
    )
    t_llm = spark_task("llm_extract", "llm_extract.py", retries=0, execution_timeout=timedelta(hours=1))

    t_check >> t_schema >> t_ingest >> t_dq_bronze >> t_clean >> t_dq_silver
    t_dq_silver >> t_enrich >> t_retry >> t_dq_gold >> t_load >> t_dq_wh
    t_dq_gold >> t_llm_gate >> t_llm
