"""Draws docs/architecture.png and docs/database_erd.png (matplotlib only).

    python docs/make_diagrams.py
"""
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.patches import FancyBboxPatch  # noqa: E402

HERE = Path(__file__).resolve().parent
NAVY, LIGHT = "#12305A", "#EEF3FA"


def box(ax, x, y, w, h, text, fc="#FFFFFF", ec="#7A8BA6", fs=8.5, bold=False):
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.02,rounding_size=0.08", fc=fc, ec=ec, lw=1.2))
    ax.text(x + w / 2, y + h / 2, text, ha="center", va="center", fontsize=fs, wrap=True,
            fontweight="bold" if bold else "normal", color="#1B2230")


def arrow(ax, x1, y1, x2, y2, style="-|>", ls="-", color="#333"):
    ax.annotate("", xy=(x2, y2), xytext=(x1, y1), arrowprops=dict(arrowstyle=style, lw=1.3, ls=ls, color=color))


def architecture():
    fig, ax = plt.subplots(figsize=(18, 9.5))
    ax.set_xlim(0, 18); ax.set_ylim(0, 9.5); ax.axis("off")
    layers = [
        ("1 Data Sources", ["Customer Reviews CSV\n(PySpark CSV reader)", "Feedback REST API\nFastAPI mock (HTTP paging)", "Customer Support DB\nPostgreSQL source_db (JDBC)"], None),
        ("2 Extraction\n(Python / PySpark)", ["jobs/ingest.py\nwatermarks per source", "Bronze Parquet\nfeedback_raw"], "#DCE8F7"),
        ("3 Processing\n(Apache Spark)", ["jobs/clean.py\nvalidate · clean · normalise\ndedupe · text_hash", "Silver Parquet\nclean · rejected · products"], "#DCE8F7"),
        ("4 AI Transformation\n(Hugging Face)", ["jobs/enrich.py\npandas_udf · tokenizer\ntwitter-roberta sentiment", "retry_failed.py\ndead-letter, ≤3 tries", "Gold Parquet\nenriched · failures · llm"], "#EBE2FA"),
        ("5 Data Modeling\n(PostgreSQL)", ["dim_product", "dim_date", "dim_category", "dim_sentiment", "fact_customer_feedback\n+ mart.summary_*"], "#DFF3E3"),
        ("6 Serving", ["Power BI Desktop\nCustomerFeedback.pbip", "Streamlit + Plotly\nlocalhost:8501"], None),
    ]
    col_w, gap, x0 = 2.6, 0.3, 0.3
    centers = []
    for i, (title, items, fc) in enumerate(layers):
        x = x0 + i * (col_w + gap)
        ax.add_patch(FancyBboxPatch((x, 2.0), col_w, 6.9, boxstyle="round,pad=0.02,rounding_size=0.1", fc="#FAFBFD", ec="#9AA8BF", ls="--"))
        box(ax, x, 8.2, col_w, 0.7, title, fc=NAVY, ec=NAVY, fs=9.5, bold=True)
        ax.texts[-1].set_color("white")
        n = len(items); h = min(1.2, 5.6 / n - 0.15)
        for j, it in enumerate(items):
            y = 7.75 - (j + 1) * (5.9 / n) + (5.9 / n - h) / 2
            box(ax, x + 0.15, y, col_w - 0.3, h, it, fc=fc or "#FFFFFF", fs=8)
        centers.append(x)
    for i in range(len(centers) - 1):
        arrow(ax, centers[i] + col_w, 5.2, centers[i + 1], 5.2)
    box(ax, 0.3, 1.05, 17.1, 0.7, "Apache Airflow 2.10 — DAG feedback_etl (manual trigger · SparkSubmitOperator):  check_sources → schema → ingest → DQ bronze → clean → DQ silver → enrich → retry → DQ gold → load warehouse → DQ warehouse  (+ optional llm_extract)",
        fc="#E4EEFB", ec="#4A78B8", fs=7.6, bold=True)
    box(ax, 0.3, 0.15, 17.1, 0.7, "Docker Compose (project feedback-pipeline): postgres 16 · spark-master + spark-worker 3.5.3 (+worker-2 profile) · airflow webserver/scheduler · mock-api · dashboard · ollama (llm profile) · volumes lake / models / pgdata",
        fc="#EEF0F3", ec="#8A93A3", fs=7.8, bold=True)
    for x in centers[1:5]:
        arrow(ax, x + col_w / 2, 1.75, x + col_w / 2, 2.0, ls=":")
    ax.text(9, 9.35, "AI-Enhanced Customer Feedback Data Pipeline — implemented architecture", ha="center", fontsize=14, fontweight="bold", color=NAVY)
    ax.text(9, 1.88, "DQ checks after Bronze / Silver / Gold / Warehouse → dq.check_results", fontsize=7.5, ha="center", color="#555")
    fig.savefig(HERE / "architecture.png", dpi=150, bbox_inches="tight")


def erd():
    tables = {
        "dw.fact_customer_feedback": (6.2, 1.0, ["PK feedback_id TEXT", "FK product_key INT", "FK date_key INT", "FK category_key INT",
                                                "FK sentiment_key SMALLINT", "source, source_record_id", "rating SMALLINT 1-5",
                                                "confidence, prob_neg, prob_neu, prob_pos", "model_name, processed_at", "batch_id, ingest_date",
                                                "verified_purchase, helpful_vote", "text_length, review_title, review_text"]),
        "dw.dim_product": (0.3, 5.6, ["PK product_key SERIAL", "UQ product_id (parent_asin)", "product_name, brand", "category_name", "average_rating, rating_number, price"]),
        "dw.dim_date": (12.3, 5.6, ["PK date_key INT YYYYMMDD", "UQ full_date", "day, month, month_name", "quarter, year", "day_of_week, day_name", "is_weekend, year_month"]),
        "dw.dim_category": (0.3, 0.6, ["PK category_key SERIAL", "UQ category_id (slug)", "category_name", "parent_category"]),
        "dw.dim_sentiment": (12.3, 0.6, ["PK sentiment_key SMALLINT", "UQ sentiment_label", "sort_order", "1 negative · 2 neutral · 3 positive"]),
    }
    fig, ax = plt.subplots(figsize=(16, 9))
    ax.set_xlim(0, 16); ax.set_ylim(0, 9.2); ax.axis("off")
    geo = {}
    for name, (x, y, cols) in tables.items():
        w = 3.8 if "fact" not in name else 4.0
        h = 0.42 * (len(cols) + 1)
        ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.02,rounding_size=0.06", fc="#FFFFFF", ec=NAVY, lw=1.4))
        ax.add_patch(FancyBboxPatch((x, y + h - 0.42), w, 0.42, boxstyle="round,pad=0.02,rounding_size=0.06", fc=NAVY, ec=NAVY))
        ax.text(x + w / 2, y + h - 0.21, name, ha="center", va="center", color="white", fontsize=10, fontweight="bold")
        for i, c in enumerate(cols):
            ax.text(x + 0.12, y + h - 0.42 * (i + 1.5), c, va="center", fontsize=8.5,
                    color="#8B1E1E" if c.startswith(("PK", "FK")) else "#1B2230")
        geo[name] = (x, y, w, h)
    fx, fy, fw, fh = geo["dw.fact_customer_feedback"]
    for dim in ("dw.dim_product", "dw.dim_date", "dw.dim_category", "dw.dim_sentiment"):
        x, y, w, h = geo[dim]
        tx = x + w if x < fx else x
        sx = fx if x < fx else fx + fw
        arrow(ax, sx, fy + fh / 2, tx, y + h / 2, style="-|>", color=NAVY)
        ax.text((sx + tx) / 2, (fy + fh / 2 + y + h / 2) / 2 + 0.15, "N : 1", fontsize=8, color=NAVY, ha="center")
    ax.text(8, 8.9, "PostgreSQL warehouse (database feedback, schema dw) — star schema", ha="center", fontsize=14, fontweight="bold", color=NAVY)
    ax.text(8, 8.45, "Grain: one successfully AI-scored review per fact row.  Also: dq.check_results, dq.pipeline_runs, ingest.watermark, mart.summary_* / *_kpis / kpi_overview",
            ha="center", fontsize=9, color="#444")
    fig.savefig(HERE / "database_erd.png", dpi=150, bbox_inches="tight")


if __name__ == "__main__":
    architecture()
    erd()
    print("written", HERE / "architecture.png", HERE / "database_erd.png")
