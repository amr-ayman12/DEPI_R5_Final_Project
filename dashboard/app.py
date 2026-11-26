"""Customer Feedback Analytics - Streamlit + Plotly dashboard (Person 6).

Reads ONLY processed data from the PostgreSQL warehouse (dw star schema, dq, mart).
Every chart is computed from the filtered star-schema query, so all numbers follow the
sidebar filters. No hard-coded or random values.

    streamlit run dashboard/app.py      (container: http://localhost:8501)
"""
from __future__ import annotations

import os
from datetime import date

import pandas as pd
import plotly.express as px
import streamlit as st
from sqlalchemy import create_engine, text

st.set_page_config(page_title="Customer Feedback Analytics", page_icon="📊", layout="wide")

SENTIMENT_COLORS = {"positive": "#2E9E6B", "neutral": "#9AA5B1", "negative": "#D64545"}
ORDER = ["negative", "neutral", "positive"]


@st.cache_resource
def engine():
    url = (f"postgresql+psycopg2://{os.environ.get('PG_USER', 'airflow')}:{os.environ.get('PG_PASSWORD', 'airflow')}"
           f"@{os.environ.get('PG_HOST', 'localhost')}:{os.environ.get('PG_PORT', '5432')}/{os.environ.get('ANALYTICS_DB', 'feedback')}")
    return create_engine(url, pool_pre_ping=True)


@st.cache_data(ttl=60, show_spinner=False)
def q(sql: str, params: dict | None = None) -> pd.DataFrame:
    with engine().connect() as conn:
        return pd.read_sql(text(sql), conn, params=params or {})


def where_clause(f: dict) -> tuple[str, dict]:
    parts, params = ["d.full_date BETWEEN :d0 AND :d1"], {"d0": f["d0"], "d1": f["d1"]}
    for key, column in (("categories", "c.category_name"), ("sentiments", "s.sentiment_label"),
                        ("products", "p.product_name")):
        if f[key]:
            names = [f"{key}_{i}" for i in range(len(f[key]))]
            parts.append(f"{column} IN ({', '.join(':' + n for n in names)})")
            params.update(dict(zip(names, f[key])))
    return " AND ".join(parts), params


BASE = """FROM dw.fact_customer_feedback f
          JOIN dw.dim_date d ON d.date_key = f.date_key
          JOIN dw.dim_product p ON p.product_key = f.product_key
          JOIN dw.dim_category c ON c.category_key = f.category_key
          JOIN dw.dim_sentiment s ON s.sentiment_key = f.sentiment_key"""

st.markdown("""<style>
 div[data-testid="stMetric"] {background: rgba(127,127,127,.06); border: 1px solid rgba(127,127,127,.18);
   padding: 14px 16px; border-radius: 12px;}
 .block-container {padding-top: 1.6rem;}
</style>""", unsafe_allow_html=True)
st.title("📊 Customer Feedback Analytics")
st.caption("Amazon Reviews 2023 · Magazine Subscriptions · sentiment by cardiffnlp/twitter-roberta-base-sentiment-latest")

try:
    bounds = q("SELECT min(d.full_date) lo, max(d.full_date) hi, count(*) n FROM dw.fact_customer_feedback f "
               "JOIN dw.dim_date d ON d.date_key = f.date_key")
except Exception as exc:  # noqa: BLE001
    st.error("Cannot reach the PostgreSQL warehouse. Start the project (scripts/start.ps1) and run the pipeline.")
    st.code(str(exc)[:500])
    st.stop()

if bounds.empty or not bounds.loc[0, "n"]:
    st.info("The warehouse is empty. Trigger the Airflow DAG `feedback_etl` (scripts/run-pipeline.ps1) and refresh.")
    st.stop()

lo, hi = bounds.loc[0, "lo"], bounds.loc[0, "hi"]
with st.sidebar:
    st.header("Filters")
    d_range = st.date_input("Review date range", value=(lo, hi), min_value=lo, max_value=hi)
    d0, d1 = (d_range if isinstance(d_range, tuple) and len(d_range) == 2 else (lo, hi))
    cats = q("SELECT DISTINCT category_name FROM dw.dim_category ORDER BY 1")["category_name"].tolist()
    sel_c = st.multiselect("Category", cats)
    sel_s = st.multiselect("Sentiment", ORDER)
    prods = q(f"SELECT p.product_name, count(*) n {BASE} GROUP BY 1 ORDER BY 2 DESC LIMIT 300")["product_name"].tolist()
    sel_p = st.multiselect("Product (top 300 by reviews)", prods)
    min_reviews = st.slider("Min. reviews for rate rankings", 1, 50, 10)
    st.caption("Data refreshes every 60 s. Source: PostgreSQL `feedback` database.")

flt = {"d0": d0, "d1": d1, "categories": sel_c, "sentiments": sel_s, "products": sel_p}
W, P = where_clause(flt)

kpi = q(f"""SELECT count(*) total,
                   sum((s.sentiment_label='positive')::int) pos, sum((s.sentiment_label='neutral')::int) neu,
                   sum((s.sentiment_label='negative')::int) neg, avg(f.rating) rating, avg(f.confidence) conf
            {BASE} WHERE {W}""", P).iloc[0]
if not kpi["total"]:
    st.warning("No reviews match the selected filters.")
    st.stop()

total = int(kpi["total"])
pct = lambda x: f"{100 * (x or 0) / total:.1f}%"  # noqa: E731
c1, c2, c3, c4, c5, c6 = st.columns(6)
c1.metric("Total reviews", f"{total:,}")
c2.metric("Positive", f"{int(kpi['pos']):,}", pct(kpi["pos"]))
c3.metric("Neutral", f"{int(kpi['neu']):,}", pct(kpi["neu"]), delta_color="off")
c4.metric("Negative", f"{int(kpi['neg']):,}", "-" + pct(kpi["neg"]), delta_color="normal")
c5.metric("Avg. rating", f"{kpi['rating']:.2f} ★")
c6.metric("Avg. confidence", f"{kpi['conf']:.1%}")

tab1, tab2, tab3, tab4 = st.tabs(["Overview", "Products & categories", "Data quality & pipeline", "Review explorer"])

with tab1:
    a, b = st.columns([1, 2])
    dist = q(f"SELECT s.sentiment_label sentiment, count(*) reviews {BASE} WHERE {W} GROUP BY 1", P)
    fig = px.pie(dist, names="sentiment", values="reviews", hole=.55, color="sentiment",
                 color_discrete_map=SENTIMENT_COLORS, category_orders={"sentiment": ORDER})
    fig.update_layout(title="Sentiment distribution", margin=dict(t=50, b=10, l=10, r=10), legend_title=None)
    a.plotly_chart(fig, use_container_width=True)
    trend = q(f"""SELECT date_trunc('month', d.full_date)::date AS month, s.sentiment_label sentiment, count(*) reviews
                  {BASE} WHERE {W} GROUP BY 1, 2 ORDER BY 1""", P)
    fig = px.area(trend, x="month", y="reviews", color="sentiment", color_discrete_map=SENTIMENT_COLORS,
                  category_orders={"sentiment": ORDER}, title="Sentiment trend over time (review month)")
    fig.update_layout(margin=dict(t=50, b=10), legend_title=None, xaxis_title=None)
    b.plotly_chart(fig, use_container_width=True)
    share = q(f"""SELECT d.year, s.sentiment_label sentiment, count(*) reviews {BASE} WHERE {W} GROUP BY 1, 2""", P)
    share["share"] = share["reviews"] / share.groupby("year")["reviews"].transform("sum")
    fig = px.bar(share, x="year", y="share", color="sentiment", color_discrete_map=SENTIMENT_COLORS,
                 category_orders={"sentiment": ORDER}, title="Sentiment share per review year")
    fig.update_layout(yaxis_tickformat=".0%", legend_title=None, margin=dict(t=50, b=10))
    st.plotly_chart(fig, use_container_width=True)

with tab2:
    a, b = st.columns(2)
    bycat = q(f"""SELECT c.category_name category, s.sentiment_label sentiment, count(*) reviews
                  {BASE} WHERE {W} GROUP BY 1, 2""", P)
    order = bycat.groupby("category")["reviews"].sum().sort_values().index.tolist()
    fig = px.bar(bycat, y="category", x="reviews", color="sentiment", orientation="h",
                 color_discrete_map=SENTIMENT_COLORS, category_orders={"sentiment": ORDER, "category": order},
                 title="Reviews by category")
    fig.update_layout(height=520, legend_title=None, yaxis_title=None, margin=dict(t=50, b=10))
    a.plotly_chart(fig, use_container_width=True)
    catrate = q(f"""SELECT c.category_name category, count(*) reviews,
                           avg((s.sentiment_label='negative')::int) negative_rate
                    {BASE} WHERE {W} GROUP BY 1 HAVING count(*) >= :minr ORDER BY 3 DESC LIMIT 15""",
                {**P, "minr": min_reviews})
    fig = px.bar(catrate.sort_values("negative_rate"), y="category", x="negative_rate", orientation="h",
                 text=catrate.sort_values("negative_rate")["reviews"].map(lambda n: f"{n:,} reviews"),
                 title="Most problematic categories (negative rate)", color_discrete_sequence=["#D64545"])
    fig.update_layout(height=520, xaxis_tickformat=".0%", yaxis_title=None, margin=dict(t=50, b=10))
    b.plotly_chart(fig, use_container_width=True)

    a, b = st.columns(2)
    top = q(f"""SELECT p.product_name product, s.sentiment_label sentiment, count(*) reviews {BASE} WHERE {W}
                AND p.product_key IN (SELECT f.product_key {BASE} WHERE {W} GROUP BY 1 ORDER BY count(*) DESC LIMIT 15)
                GROUP BY 1, 2""", P)
    order = top.groupby("product")["reviews"].sum().sort_values().index.tolist()
    fig = px.bar(top, y="product", x="reviews", color="sentiment", orientation="h", color_discrete_map=SENTIMENT_COLORS,
                 category_orders={"sentiment": ORDER, "product": order}, title="Top 15 products by reviews")
    fig.update_layout(height=560, legend_title=None, yaxis_title=None, margin=dict(t=50, b=10))
    a.plotly_chart(fig, use_container_width=True)
    neg = q(f"""SELECT p.product_name product, count(*) reviews, sum((s.sentiment_label='negative')::int) negative,
                       avg((s.sentiment_label='negative')::int) negative_rate, avg(f.rating) avg_rating
                {BASE} WHERE {W} GROUP BY 1 HAVING count(*) >= :minr
                ORDER BY negative_rate DESC, negative DESC LIMIT 15""", {**P, "minr": min_reviews})
    fig = px.bar(neg.sort_values("negative_rate"), y="product", x="negative_rate", orientation="h",
                 hover_data=["reviews", "negative", "avg_rating"], color_discrete_sequence=["#D64545"],
                 title=f"Highest negative review rate (≥ {min_reviews} reviews)")
    fig.update_layout(height=560, xaxis_tickformat=".0%", yaxis_title=None, margin=dict(t=50, b=10))
    b.plotly_chart(fig, use_container_width=True)
    st.subheader("Products with the most negative reviews")
    st.dataframe(q(f"""SELECT p.product_name product, p.brand, c.category_name category, count(*) reviews,
                              sum((s.sentiment_label='negative')::int) negative_reviews,
                              round(avg((s.sentiment_label='negative')::int)::numeric, 3) negative_rate,
                              round(avg(f.rating)::numeric, 2) avg_rating
                       {BASE} WHERE {W} GROUP BY 1, 2, 3 ORDER BY negative_reviews DESC LIMIT 25""", P),
                 use_container_width=True, hide_index=True)

with tab3:
    proc = q("SELECT * FROM mart.summary_processing ORDER BY ingest_date")
    if proc.empty:
        st.info("No processing statistics yet.")
    else:
        a, b, c, d = st.columns(4)
        a.metric("Silver records", f"{int(proc.silver_records.sum()):,}")
        b.metric("Rejected records", f"{int(proc.rejected_records.sum()):,}")
        c.metric("Inference OK", f"{int(proc.scored_ok.sum()):,}")
        d.metric("Inference failed", f"{int(proc.scored_failed.sum()):,}")
        st.dataframe(proc, use_container_width=True, hide_index=True)
    st.subheader("Latest data-quality results")
    dq = q("""SELECT stage, check_name, passed, severity, failed_records, run_date, checked_at, run_id, details::text AS details
              FROM dq.check_results WHERE run_id = (SELECT run_id FROM dq.check_results ORDER BY checked_at DESC LIMIT 1)
                 OR checked_at >= (SELECT max(checked_at) - interval '6 hours' FROM dq.check_results)
              ORDER BY checked_at DESC, stage, check_name LIMIT 300""")
    if dq.empty:
        st.info("No data-quality results yet.")
    else:
        latest = dq.drop_duplicates(["stage", "check_name"])
        a, b, c = st.columns(3)
        a.metric("Checks (latest)", len(latest))
        b.metric("Passed", int(latest.passed.sum()))
        c.metric("Failed", int((~latest.passed).sum()))
        st.dataframe(latest, use_container_width=True, hide_index=True)
    st.subheader("Pipeline runs")
    runs = q("""SELECT job_name, run_date, status, rows_in, rows_out, round(duration_sec::numeric, 1) duration_sec,
                       finished_at, run_id FROM dq.pipeline_runs ORDER BY finished_at DESC LIMIT 50""")
    if runs.empty:
        st.info("No runs logged yet.")
    else:
        st.dataframe(runs, use_container_width=True, hide_index=True)

with tab4:
    sample = q(f"""SELECT d.full_date review_date, p.product_name product, c.category_name category,
                          s.sentiment_label sentiment, round(f.confidence::numeric, 3) confidence, f.rating,
                          f.review_title, left(f.review_text, 400) review_text
                   {BASE} WHERE {W} ORDER BY d.full_date DESC LIMIT 200""", P)
    st.dataframe(sample, use_container_width=True, hide_index=True)
    try:
        llm = q("SELECT * FROM mart.llm_extraction ORDER BY extracted_at DESC LIMIT 100")
        if not llm.empty:
            st.subheader("LLM extraction (optional extension)")
            st.dataframe(llm, use_container_width=True, hide_index=True)
    except Exception:  # noqa: BLE001
        pass

st.caption(f"Rendered {date.today().isoformat()} · {total:,} reviews in current selection")
