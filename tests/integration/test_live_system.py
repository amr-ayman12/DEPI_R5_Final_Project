"""Live integration tests against the running Docker stack (run inside airflow-scheduler).

They read the real Parquet lake (/opt/lake), the real PostgreSQL databases and the real
HTTP services, so they only pass after at least one successful pipeline run.
"""
import json
import os
import urllib.request
from pathlib import Path

import pytest

psycopg2 = pytest.importorskip("psycopg2")
pq = pytest.importorskip("pyarrow.parquet")
pads = pytest.importorskip("pyarrow.dataset")

LAKE = Path(os.environ.get("DATA_ROOT", "/opt/lake"))
API = os.environ.get("API_URL", "http://mock-api:8000/reviews")


def pg(db):
    return psycopg2.connect(host=os.environ.get("PG_HOST", "postgres"), dbname=db,
                            user=os.environ.get("PG_USER", "airflow"), password=os.environ.get("PG_PASSWORD", "airflow"))


def one(db, sql):
    with pg(db) as conn, conn.cursor() as cur:
        cur.execute(sql)
        return cur.fetchone()


def get(url):
    with urllib.request.urlopen(url, timeout=15) as r:
        return r.status, json.loads(r.read())


def dataset(path):
    return pads.dataset(str(path), format="parquet", partitioning="hive").to_table()


# ---------------------------------------------------------------- sources
def test_mock_api_serves_dataset_over_http_with_pagination():
    status, health = get(API.rsplit("/reviews", 1)[0] + "/health")
    assert status == 200 and health["total_reviews"] > 0
    ids, page = [], 1
    while True:
        _, body = get(f"{API}?page={page}&page_size=500")
        ids += [r["source_record_id"] for r in body["data"]]
        if page >= body["total_pages"]:
            break
        page += 1
    assert len(ids) == len(set(ids)) == health["total_reviews"]


def test_source_database_is_separate_and_loaded():
    (n,) = one("source_db", "SELECT count(*) FROM source.reviews")
    assert n > 0
    (tables,) = one("feedback", "SELECT count(*) FROM information_schema.tables WHERE table_schema = 'source'")
    assert tables == 0          # the warehouse database holds no source tables


# ---------------------------------------------------------------- lake
def test_bronze_has_all_three_sources_and_no_duplicate_records():
    t = dataset(LAKE / "bronze" / "feedback_raw").select(["source", "source_record_id"]).to_pandas()
    assert set(t["source"]) == {"csv", "api", "jdbc"}
    assert not t.duplicated(["source", "source_record_id"]).any()   # across ALL ingest dates


def test_watermark_counts_reconcile_with_bronze():
    t = dataset(LAKE / "bronze" / "feedback_raw").select(["source"]).to_pandas()
    with pg("feedback") as conn, conn.cursor() as cur:
        cur.execute("SELECT source, sum(rows_read) FROM ingest.watermark WHERE status = 'success' GROUP BY source")
        wm = {s: int(n) for s, n in cur.fetchall()}
    assert wm == t["source"].value_counts().to_dict()


def test_silver_unique_and_reconciled():
    clean = dataset(LAKE / "silver" / "feedback_clean").select(["feedback_id"]).to_pandas()
    assert clean["feedback_id"].is_unique
    bronze = dataset(LAKE / "bronze" / "feedback_raw").num_rows
    rej_path = LAKE / "silver" / "feedback_rejected"
    rejected = dataset(rej_path).num_rows if rej_path.exists() and any(rej_path.iterdir()) else 0
    assert len(clean) + rejected <= bronze


def test_gold_is_real_model_output():
    g = dataset(LAKE / "gold" / "feedback_enriched").to_pandas()
    ok = g[g.status == "ok"]
    assert len(ok) > 0 and g["feedback_id"].is_unique
    assert set(ok.sentiment) <= {"negative", "neutral", "positive"} and len(set(ok.sentiment)) == 3
    assert ((ok.prob_neg + ok.prob_neu + ok.prob_pos - 1).abs() < 1e-4).all()
    assert (ok.model_name == "cardiffnlp/twitter-roberta-base-sentiment-latest").all()
    assert ok.confidence.nunique() > len(ok) * 0.5       # real probabilities, not constants


# ---------------------------------------------------------------- warehouse
def test_star_schema_matches_gold_and_marts():
    g = dataset(LAKE / "gold" / "feedback_enriched").to_pandas()
    (fact,) = one("feedback", "SELECT count(*) FROM dw.fact_customer_feedback")
    assert fact == int((g.status == "ok").sum())
    (orphans,) = one("feedback", """SELECT count(*) FROM dw.fact_customer_feedback f
        LEFT JOIN dw.dim_product p USING (product_key) LEFT JOIN dw.dim_date d USING (date_key)
        LEFT JOIN dw.dim_category c USING (category_key) LEFT JOIN dw.dim_sentiment s USING (sentiment_key)
        WHERE p.product_id IS NULL OR d.full_date IS NULL OR c.category_id IS NULL OR s.sentiment_label IS NULL""")
    assert orphans == 0
    for mart in ("summary_sentiment", "summary_category", "summary_product"):
        (n,) = one("feedback", f"SELECT sum(reviews) FROM mart.{mart}")
        assert n == fact, mart
    (kpi,) = one("feedback", "SELECT total_reviews FROM mart.kpi_overview")
    assert kpi == fact


def test_fact_sentiment_matches_gold_exactly():
    g = dataset(LAKE / "gold" / "feedback_enriched").to_pandas()
    expected = g[g.status == "ok"].sentiment.value_counts().to_dict()
    with pg("feedback") as conn, conn.cursor() as cur:
        cur.execute("SELECT s.sentiment_label, count(*) FROM dw.fact_customer_feedback f "
                    "JOIN dw.dim_sentiment s USING (sentiment_key) GROUP BY 1")
        assert dict(cur.fetchall()) == expected


def test_latest_dq_runs_have_no_critical_failures():
    with pg("feedback") as conn, conn.cursor() as cur:
        cur.execute("""SELECT stage, check_name FROM dq.check_results
                       WHERE run_id = (SELECT run_id FROM dq.check_results WHERE stage = 'warehouse'
                                       ORDER BY checked_at DESC LIMIT 1)
                         AND NOT passed AND severity = 'critical'""")
        assert cur.fetchall() == []


# ---------------------------------------------------------------- serving
def test_dashboard_is_up():
    with urllib.request.urlopen("http://dashboard:8501/_stcore/health", timeout=10) as r:
        assert r.status == 200
