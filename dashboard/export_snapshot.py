"""Export the warehouse tables the dashboard reads into Parquet files (dashboard/snapshot/).

The snapshot lets the same app.py run where the PostgreSQL warehouse is not reachable,
e.g. Streamlit Community Cloud. Locally the dashboard keeps reading PostgreSQL.

    # inside the dashboard container (repo is mounted read-only, so write to /tmp and copy out):
    docker compose exec dashboard python /opt/project/dashboard/export_snapshot.py /tmp/snapshot
    docker compose cp dashboard:/tmp/snapshot/. dashboard/snapshot/
"""
from __future__ import annotations

import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
from sqlalchemy import create_engine, text

# table -> SELECT (only the columns the dashboard uses; review text cut to what it shows)
TABLES = {
    "dw.fact_customer_feedback": """SELECT date_key, product_key, category_key, sentiment_key,
                                           rating, confidence, review_title, left(review_text, 400) review_text
                                    FROM dw.fact_customer_feedback""",
    "dw.dim_date": "SELECT * FROM dw.dim_date",
    "dw.dim_product": "SELECT product_key, product_name FROM dw.dim_product",
    "dw.dim_category": "SELECT * FROM dw.dim_category",
    "dw.dim_sentiment": "SELECT * FROM dw.dim_sentiment",
    "mart.summary_processing": "SELECT * FROM mart.summary_processing",
    "dq.check_results": "SELECT * FROM dq.check_results",
    "dq.pipeline_runs": "SELECT * FROM dq.pipeline_runs ORDER BY finished_at DESC LIMIT 200",
    "mart.llm_extraction": "SELECT * FROM mart.llm_extraction ORDER BY extracted_at DESC LIMIT 100",
}


def main(out_dir: str) -> None:
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    url = (f"postgresql+psycopg2://{os.environ.get('PG_USER', 'airflow')}:{os.environ.get('PG_PASSWORD', 'airflow')}"
           f"@{os.environ.get('PG_HOST', 'localhost')}:{os.environ.get('PG_PORT', '5432')}/{os.environ.get('ANALYTICS_DB', 'feedback')}")
    eng = create_engine(url)
    with eng.connect() as conn:
        for name, sql in TABLES.items():
            try:
                df = pd.read_sql(text(sql), conn)
            except Exception as exc:  # noqa: BLE001  (optional tables such as mart.llm_extraction)
                conn.rollback()
                print(f"skip {name}: {str(exc).splitlines()[0]}")
                continue
            for col in df.columns:
                if isinstance(df[col].dtype, pd.DatetimeTZDtype):  # tz-aware -> naive UTC
                    df[col] = df[col].dt.tz_convert("UTC").dt.tz_localize(None)
                elif df[col].dtype == object:  # JSON/mixed columns (e.g. dq details) -> text
                    kinds = {type(v) for v in df[col].dropna()}
                    if len(kinds) > 1 or kinds & {dict, list}:
                        df[col] = df[col].map(lambda v: None if v is None else
                                              (v if isinstance(v, str) else json.dumps(v, default=str)))
            df.to_parquet(out / f"{name}.parquet", index=False, compression="zstd")
            print(f"{name}: {len(df):,} rows")
    (out / "SNAPSHOT_DATE.txt").write_text(datetime.now(timezone.utc).strftime("%Y-%m-%d"), encoding="utf-8")


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else str(Path(__file__).parent / "snapshot"))
