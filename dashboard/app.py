"""Customer Feedback Analytics - Streamlit + Plotly dashboard (Person 6).

Card-style design (navy header, white rounded cards, dark highlight cards, teal accents).
Reads ONLY processed data from the PostgreSQL warehouse (dw star schema, dq, mart).
Every number follows the header filters (year + filter popover). No hard-coded values.

    streamlit run dashboard/app.py      (container: http://localhost:8501)
"""
from __future__ import annotations

import base64
import os
import re
from pathlib import Path

import pandas as pd
import plotly.graph_objects as go
import streamlit as st
from sqlalchemy import create_engine, text

st.set_page_config(page_title="Customer Feedback Analytics", page_icon="📊", layout="wide",
                   initial_sidebar_state="collapsed")

# ------------------------------------------------------------------ palette
NAVY, NAVY2, INK = "#1E2A4A", "#2A3A63", "#1B2440"
TEAL, TEAL2, BLUE, SLATE = "#1FB5C6", "#4FD8E0", "#3B82C4", "#3C4A6E"
MUTED, GRID = "#8A94A8", "#E6EAF1"
SENT = {"positive": TEAL, "neutral": "#5B6B95", "negative": NAVY}
SENT_DARK = {"positive": TEAL2, "neutral": "#8FA3D9", "negative": "#FF7A90"}
ORDER = ["positive", "neutral", "negative"]
FONT = "Inter, 'Segoe UI', Helvetica, Arial, sans-serif"

LOGO = base64.b64encode((Path(__file__).parent / "assets" / "aws_logo.svg").read_bytes()).decode()

# ------------------------------------------------------------------ styling
st.markdown(f"""
<style>
  @import url('https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700;800&display=swap');
  html, body, [class*="css"], .stApp {{ font-family: {FONT}; }}
  .stApp {{ background: linear-gradient(180deg,#8A98B2 0%,#9AA7BE 100%); }}
  header[data-testid="stHeader"] {{ background: transparent; height: 0; }}
  [data-testid="stSidebar"], [data-testid="collapsedControl"] {{ display: none; }}
  .block-container {{ padding: 1.2rem 2.2rem 2rem; max-width: 1500px; }}
  /* app frame */
  .st-key-frame {{ background:#C9D2E1; border-radius:28px; padding:0 0 22px; box-shadow:0 18px 50px rgba(20,30,60,.28); overflow:hidden; }}
  .st-key-topbar {{ background:{NAVY}; padding:14px 26px 10px; margin-bottom:6px; }}
  .st-key-body {{ padding:6px 22px 0; }}
  .brand {{ display:flex; align-items:center; gap:14px; color:#fff; }}
  .brand img {{ height:34px; }}
  .brand .t1 {{ font-size:17px; font-weight:800; letter-spacing:.2px; }}
  .brand .t2 {{ font-size:11.5px; color:#AFC0DE; margin-top:1px; }}
  /* segmented controls in the top bar = pills */
  .st-key-topbar [data-testid="stButtonGroup"] button {{ background:transparent; color:#DCE4F5; border:1.4px solid #5C6E9C;
      border-radius:999px !important; margin:0 3px; padding:4px 12px; font-size:12.5px; font-weight:600; }}
  .st-key-topbar [data-testid="stButtonGroup"] button[kind="segmented_controlActive"] {{ color:{TEAL2}; border-color:{TEAL};
      background:rgba(31,181,198,.12); box-shadow:0 0 0 2px rgba(31,181,198,.25); }}
  .st-key-years [data-testid="stButtonGroup"] button {{ border:none !important; color:#7F8DB0; padding:4px 6px; margin:0 1px; }}
  .st-key-years [data-testid="stButtonGroup"] button[kind="segmented_controlActive"] {{ color:{TEAL2}; background:transparent; box-shadow:none; font-weight:800; }}
  .st-key-topbar [data-testid="stPopover"] button {{ background:transparent; color:#DCE4F5; border:1.4px solid #5C6E9C; border-radius:999px; }}
  /* cards */
  [class*="st-key-card"] {{ background:#FFFFFF; border-radius:22px; padding:16px 0 10px; box-shadow:0 8px 22px rgba(30,42,74,.13); }}
  [class*="st-key-dark"] {{ background:linear-gradient(160deg,{NAVY2} 0%,{NAVY} 60%,#16203B 100%); border-radius:22px;
      padding:16px 0 10px; box-shadow:0 10px 26px rgba(16,24,48,.35); color:#fff; }}
  [class*="st-key-dark"] p, [class*="st-key-dark"] span, [class*="st-key-dark"] div {{ color:#fff; }}
  /* Streamlit sizes children to the card's full width and ignores its padding -> keep them inside */
  [class*="st-key-card"] > div, [class*="st-key-dark"] > div,
  [class*="st-key-card"] [data-testid="stElementContainer"], [class*="st-key-dark"] [data-testid="stElementContainer"],
  [class*="st-key-card"] [data-testid="stHorizontalBlock"], [class*="st-key-dark"] [data-testid="stHorizontalBlock"],
  [class*="st-key-card"] .stMarkdown, [class*="st-key-dark"] .stMarkdown,
  [class*="st-key-card"] [data-testid="stPlotlyChart"], [class*="st-key-dark"] [data-testid="stPlotlyChart"],
  [class*="st-key-card"] [data-testid="stDataFrame"] {{
      width:100% !important; max-width:100% !important; min-width:0 !important; }}
  [class*="st-key-card"], [class*="st-key-dark"] {{ overflow:hidden; }}
  [class*="st-key-card"] .stMarkdown, [class*="st-key-dark"] .stMarkdown {{ padding:0 18px; box-sizing:border-box; }}
  [class*="st-key-card"] [data-testid="stHorizontalBlock"] .stMarkdown, [class*="st-key-dark"] [data-testid="stHorizontalBlock"] .stMarkdown {{ padding:0 6px; }}
  [class*="st-key-card"] [data-testid="stHorizontalBlock"], [class*="st-key-dark"] [data-testid="stHorizontalBlock"] {{ padding:0 12px; box-sizing:border-box; }}
  [class*="st-key-card"] [data-testid="stDataFrame"] {{ padding:0 14px; box-sizing:border-box; }}
  .ct {{ font-size:15.5px; font-weight:800; color:{INK}; margin:0 0 2px; }}
  .cs {{ font-size:11.5px; color:{MUTED}; margin:0 0 6px; }}
  .dt {{ font-size:15.5px; font-weight:800; color:#fff; margin:0 0 2px; }}
  .ds {{ font-size:11.5px; color:#9FB0D6; margin:0 0 6px; }}
  .big {{ font-size:30px; font-weight:800; color:#fff; line-height:1.1; }}
  .chip {{ display:inline-block; font-size:11px; font-weight:700; color:{TEAL2}; background:rgba(79,216,224,.12);
      border-radius:999px; padding:2px 9px; margin-left:6px; }}
  .row {{ display:flex; justify-content:space-between; align-items:center; font-size:12.5px; color:#55607A; margin:7px 0 3px; }}
  .row b {{ color:{INK}; }}
  .bar {{ height:6px; background:{GRID}; border-radius:6px; overflow:hidden; }}
  .bar > i {{ display:block; height:100%; border-radius:6px; }}
  .legend {{ font-size:12.5px; color:#55607A; border-collapse:collapse; border:none !important; }}
  .legend tr, .legend td, .legend th {{ border:none !important; background:transparent !important; }}
  .st-key-topbar [data-testid="stButtonGroup"] {{ flex-wrap:nowrap; }}
  .st-key-topbar button, .st-key-topbar button p {{ white-space:nowrap !important; }}
  .legend td {{ padding:3px 8px 3px 0; }}
  .dot {{ display:inline-block; width:9px; height:9px; border-radius:50%; margin-right:8px; }}
  .kpi {{ text-align:center; background:#F3F6FB; border-radius:16px; padding:10px 6px; }}
  .kpi .v {{ font-size:22px; font-weight:800; color:{INK}; }}
  .kpi .l {{ font-size:11px; color:{MUTED}; }}
  div[data-testid="stDataFrame"] {{ border-radius:14px; overflow:hidden; }}
  .foot {{ text-align:center; color:#E8EDF6; font-size:11.5px; margin-top:14px; }}
</style>""", unsafe_allow_html=True)


# ------------------------------------------------------------------ data access
# Live mode reads the PostgreSQL warehouse. When it is not reachable (e.g. Streamlit Community
# Cloud) and dashboard/snapshot/ exists, the same SQL runs on DuckDB over a Parquet export of the
# warehouse tables (dashboard/export_snapshot.py). DASHBOARD_DATA=postgres|snapshot forces a mode.
SNAPSHOT_DIR = Path(__file__).parent / "snapshot"


@st.cache_resource
def backend():
    mode = os.environ.get("DASHBOARD_DATA", "auto")
    if mode != "snapshot":
        url = (f"postgresql+psycopg2://{os.environ.get('PG_USER', 'airflow')}:{os.environ.get('PG_PASSWORD', 'airflow')}"
               f"@{os.environ.get('PG_HOST', 'localhost')}:{os.environ.get('PG_PORT', '5432')}/{os.environ.get('ANALYTICS_DB', 'feedback')}")
        eng = create_engine(url, pool_pre_ping=True, connect_args={"connect_timeout": 3})
        try:
            with eng.connect() as conn:
                conn.execute(text("SELECT 1"))
            return "postgres", eng
        except Exception:  # noqa: BLE001
            if mode == "postgres" or not SNAPSHOT_DIR.is_dir():
                return "postgres", eng  # the guard below shows the connection error
    import duckdb
    con = duckdb.connect()
    for f in sorted(SNAPSHOT_DIR.glob("*.parquet")):
        schema, table = f.stem.split(".", 1)
        con.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
        con.execute(f"CREATE TABLE {schema}.{table} AS SELECT * FROM read_parquet('{f.as_posix()}')")
    return "snapshot", con


@st.cache_data(ttl=60, show_spinner=False)
def q(sql: str, params: dict | None = None) -> pd.DataFrame:
    kind, be = backend()
    if kind == "postgres":
        with be.connect() as conn:
            return pd.read_sql(text(sql), conn, params=params or {})
    duck_sql = re.sub(r"(?<!:):([A-Za-z_]\w*)", r"$\1", sql)  # :name -> $name (leaves ::casts alone)
    return be.cursor().execute(duck_sql, params or {}).df()


DATA_MODE = backend()[0]
SNAPSHOT_DATE = ((SNAPSHOT_DIR / "SNAPSHOT_DATE.txt").read_text(encoding="utf-8").strip()
                 if DATA_MODE == "snapshot" and (SNAPSHOT_DIR / "SNAPSHOT_DATE.txt").exists() else "")


BASE = """FROM dw.fact_customer_feedback f
          JOIN dw.dim_date d ON d.date_key = f.date_key
          JOIN dw.dim_product p ON p.product_key = f.product_key
          JOIN dw.dim_category c ON c.category_key = f.category_key
          JOIN dw.dim_sentiment s ON s.sentiment_key = f.sentiment_key"""


def where_clause(f: dict) -> tuple[str, dict]:
    parts, params = ["1=1"], {}
    if f["year"] is not None:
        parts.append("d.year = :yr")
        params["yr"] = int(f["year"])
    for key, column in (("categories", "c.category_name"), ("sentiments", "s.sentiment_label"),
                        ("products", "p.product_name")):
        if f[key]:
            names = [f"{key}_{i}" for i in range(len(f[key]))]
            parts.append(f"{column} IN ({', '.join(':' + n for n in names)})")
            params.update(dict(zip(names, f[key])))
    return " AND ".join(parts), params


def fmt(n: float) -> str:
    n = float(n or 0)
    return f"{n/1000:.1f}k" if abs(n) >= 1000 else f"{n:,.0f}"


def style(fig, dark=False, h=230, legend=False):
    fg = "#C9D4EE" if dark else MUTED
    fig.update_layout(height=h, margin=dict(l=18, r=18, t=8, b=6), paper_bgcolor="rgba(0,0,0,0)",
                      plot_bgcolor="rgba(0,0,0,0)", font=dict(family=FONT, size=11, color=fg),
                      showlegend=legend, legend=dict(orientation="h", yanchor="bottom", y=1.0, x=0, font=dict(size=11, color=fg), bgcolor="rgba(0,0,0,0)"),
                      hoverlabel=dict(font_family=FONT))
    fig.update_xaxes(showgrid=False, zeroline=False, linecolor="rgba(0,0,0,0)", tickfont=dict(size=10, color=fg))
    fig.update_yaxes(gridcolor="rgba(255,255,255,.08)" if dark else GRID, zeroline=False, tickfont=dict(size=10, color=fg))
    return fig


CFG = {"displayModeBar": False}


def short(name: str) -> str:
    """Compact category label for the radar axis (e.g. "Cooking, Food & Wine" -> "Cooking")."""
    first = name.split(",")[0].split(" & ")[0]
    return first if len(first) <= 12 else first.split()[0]

# ------------------------------------------------------------------ guard: DB reachable and not empty
try:
    years_df = q(f"SELECT DISTINCT d.year {BASE} ORDER BY 1")
except Exception as exc:  # noqa: BLE001
    st.error("Cannot reach the PostgreSQL warehouse. Start the project (scripts/start.ps1) and run the pipeline.")
    st.code(str(exc)[:500])
    st.stop()
if years_df.empty:
    st.info("The warehouse is empty. Trigger the Airflow DAG `feedback_etl` (scripts/run-pipeline.ps1) and refresh.")
    st.stop()
years = [int(y) for y in years_df["year"]]

# ------------------------------------------------------------------ frame + top bar
frame = st.container(key="frame")
with frame:
    top = st.container(key="topbar")
    with top:
        c_brand, c_nav, c_filter, c_year = st.columns([2.7, 4.4, 0.95, 2.1], vertical_alignment="center")
        c_brand.markdown(
            f'<div class="brand"><img src="data:image/svg+xml;base64,{LOGO}" alt="aws"/>'
            f'<div><div class="t1">Customer&nbsp;Feedback</div><div class="t2">AI sentiment analytics</div></div></div>',
            unsafe_allow_html=True)
        with c_nav:
            page = st.segmented_control("Page", ["Dashboard", "Products", "Data Quality", "Reviews"],
                                        default="Dashboard", label_visibility="collapsed", key="nav") or "Dashboard"
        with c_filter:
            with st.popover("Filters", use_container_width=True):
                cats = q("SELECT DISTINCT category_name FROM dw.dim_category ORDER BY 1")["category_name"].tolist()
                sel_c = st.multiselect("Category", cats)
                sel_s = st.multiselect("Sentiment", ORDER)
                prods = q(f"SELECT p.product_name, count(*) n {BASE} GROUP BY 1 ORDER BY 2 DESC LIMIT 300")["product_name"].tolist()
                sel_p = st.multiselect("Product (top 300)", prods)
                min_reviews = st.slider("Min. reviews for rate rankings", 1, 50, 10)
        with c_year:
            with st.container(key="years"):
                yr_opts = ["All"] + [str(y) for y in years[-3:]]
                yr = st.segmented_control("Year", yr_opts, default="All", label_visibility="collapsed", key="yr") or "All"

    flt = {"year": None if yr == "All" else int(yr), "categories": sel_c, "sentiments": sel_s, "products": sel_p}
    W, P = where_clause(flt)
    kpi = q(f"""SELECT count(*) total, sum((s.sentiment_label='positive')::int) pos,
                       sum((s.sentiment_label='neutral')::int) neu, sum((s.sentiment_label='negative')::int) neg,
                       avg(f.rating) rating, avg(f.confidence) conf {BASE} WHERE {W}""", P).iloc[0]
    total = int(kpi["total"] or 0)

    body = st.container(key="body")
    with body:
        if not total:
            st.warning("No reviews match the selected filters.")
            st.stop()
        pos, neu, neg = int(kpi["pos"]), int(kpi["neu"]), int(kpi["neg"])
        pct = lambda x: 100 * x / total  # noqa: E731

        # ============================================================ DASHBOARD
        if page == "Dashboard":
            r1 = st.columns([1, 1.6, 1.05], gap="medium")
            # ---- hero (dark) card
            with r1[0]:
                with st.container(key="dark_hero"):
                    monthly = q(f"""SELECT date_trunc('month', d.full_date)::date m, count(*) n {BASE} WHERE {W}
                                    GROUP BY 1 ORDER BY 1""", P)
                    st.markdown(f'<div class="dt">Total reviews <span class="big" style="font-size:26px;margin-left:8px">{total:,}</span></div>'
                                f'<div class="ds">scored by RoBERTa · avg rating <b style="color:#fff">{kpi["rating"]:.2f} ★</b></div>',
                                unsafe_allow_html=True)
                    a, b = st.columns([1.5, 1])
                    a.markdown(f'<div class="big">{pct(pos):.1f}%</div><div class="ds">positive sentiment</div>', unsafe_allow_html=True)
                    ring = go.Figure(go.Pie(values=[kpi["conf"], 1 - kpi["conf"]], hole=.78, sort=False, direction="clockwise",
                                            marker=dict(colors=[TEAL2, "rgba(255,255,255,.12)"]), textinfo="none", hoverinfo="skip"))
                    ring.add_annotation(text=f"{kpi['conf']:.0%}", showarrow=False, font=dict(size=14, color="#fff", family=FONT))
                    b.plotly_chart(style(ring, dark=True, h=88), use_container_width=True, config=CFG)
                    spark = go.Figure(go.Scatter(x=monthly["m"], y=monthly["n"], mode="lines", line=dict(color=TEAL2, width=2.4, shape="spline"),
                                                 fill="tozeroy", fillcolor="rgba(79,216,224,.12)", hovertemplate="%{x|%b %Y}: %{y:,} reviews<extra></extra>"))
                    spark.update_xaxes(visible=False)
                    spark.update_yaxes(visible=False)
                    st.plotly_chart(style(spark, dark=True, h=92), use_container_width=True, config=CFG)
                    st.markdown(f'<div class="ds">Model confidence <span class="chip">{kpi["conf"]:.1%}</span></div>', unsafe_allow_html=True)
                # ---- sentiment "goals" card
                with st.container(key="card_sent"):
                    st.markdown(f'<div class="ct">Sentiment mix <span style="float:right">{fmt(total)}</span></div>', unsafe_allow_html=True)
                    rows = ""
                    for lab, n in (("positive", pos), ("neutral", neu), ("negative", neg)):
                        rows += (f'<div class="row"><span><span class="dot" style="background:{SENT[lab]}"></span>{lab.title()}</span>'
                                 f'<span><b>{n:,}</b> · {pct(n):.1f}%</span></div>'
                                 f'<div class="bar"><i style="width:{pct(n):.1f}%;background:{SENT[lab]}"></i></div>')
                    st.markdown(rows + "<div style='height:8px'></div>", unsafe_allow_html=True)

            # ---- inflow bar card + budget donut card
            with r1[1]:
                with st.container(key="card_inflow"):
                    if flt["year"] is None:
                        per = q(f"SELECT d.year::text k, count(*) n {BASE} WHERE {W} GROUP BY 1 ORDER BY 1", P)
                        sub = "reviews per year"
                    else:
                        per = q(f"SELECT d.month k, left(d.month_name,3) lbl, count(*) n {BASE} WHERE {W} GROUP BY 1, 2 ORDER BY 1", P)
                        per["k"] = per["lbl"].str.upper()
                        sub = f"reviews per month · {flt['year']}"
                    top3 = set(per.nlargest(3, "n")["k"])
                    colors = [TEAL if k in top3 else SLATE for k in per["k"]]
                    bars = go.Figure(go.Bar(x=per["k"], y=per["n"], marker=dict(color=colors, cornerradius=6),
                                            text=[fmt(n) if k in top3 else "" for k, n in zip(per["k"], per["n"])],
                                            textposition="outside", textfont=dict(size=10, color=INK),
                                            hovertemplate="%{x}: %{y:,}<extra></extra>"))
                    st.markdown(f'<div class="ct">Review inflow <span style="float:right">{total:,}</span></div><div class="cs">{sub}</div>',
                                unsafe_allow_html=True)
                    bars.update_yaxes(range=[0, float(per["n"].max()) * 1.2])
                    st.plotly_chart(style(bars, h=205), use_container_width=True, config=CFG)
                with st.container(key="card_budget"):
                    st.markdown('<div class="ct">Sentiment distribution</div><div class="cs">share of AI-scored reviews</div>', unsafe_allow_html=True)
                    a, b = st.columns([1, 1.25], vertical_alignment="center")
                    donut = go.Figure(go.Pie(labels=ORDER, values=[pos, neu, neg], hole=.62, sort=False,
                                             marker=dict(colors=[SENT[o] for o in ORDER], line=dict(color="#fff", width=3)),
                                             textinfo="none", hovertemplate="%{label}: %{value:,} (%{percent})<extra></extra>"))
                    donut.add_annotation(text=f"<b>{fmt(total)}</b>", showarrow=False, font=dict(size=20, color=INK, family=FONT))
                    a.plotly_chart(style(donut, h=180), use_container_width=True, config=CFG)
                    leg = "<table class='legend'>" + "".join(
                        f"<tr><td><span class='dot' style='background:{SENT[o]}'></span>{o.title()}</td><td>{pct(n):.0f}%</td><td><b>{n:,}</b></td></tr>"
                        for o, n in zip(ORDER, [pos, neu, neg])) + "</table>"
                    b.markdown(leg + f"<div class='kpi' style='margin-top:10px'><div class='v'>{kpi['rating']:.2f} ★</div>"
                               "<div class='l'>average rating</div></div>", unsafe_allow_html=True)

            # ---- radar + category donut
            with r1[2]:
                cat = q(f"""SELECT c.category_name category, count(*) n, avg((s.sentiment_label='negative')::int) neg_rate
                            {BASE} WHERE {W} GROUP BY 1 ORDER BY 2 DESC""", P)
                with st.container(key="card_radar"):
                    st.markdown('<div class="ct">Structure</div><div class="cs">negative rate · top 6 categories</div>', unsafe_allow_html=True)
                    t6 = cat.head(6)
                    radar = go.Figure(go.Scatterpolar(r=list(t6["neg_rate"] * 100) + [t6["neg_rate"].iloc[0] * 100],
                                                      theta=[short(c) for c in t6["category"]] + [short(t6["category"].iloc[0])],
                                                      fill="toself", fillcolor="rgba(31,181,198,.28)", line=dict(color=TEAL, width=2),
                                                      marker=dict(size=6, color=NAVY), hovertemplate="%{theta}: %{r:.1f}% negative<extra></extra>"))
                    radar.update_layout(polar=dict(bgcolor="rgba(0,0,0,0)", radialaxis=dict(showticklabels=False, gridcolor=GRID, linecolor=GRID),
                                                   angularaxis=dict(gridcolor=GRID, linecolor=GRID, tickfont=dict(size=9.5))),
                                        margin=dict(l=46, r=46, t=18, b=18))
                    st.plotly_chart(style(radar, h=205).update_layout(margin=dict(l=48, r=48, t=20, b=20)), use_container_width=True, config=CFG)
                with st.container(key="card_costs"):
                    st.markdown('<div class="ct">Categories</div><div class="cs">reviews per category</div>', unsafe_allow_html=True)
                    c5 = cat.head(4)
                    other = int(cat["n"].iloc[4:].sum())
                    labels, vals = list(c5["category"]) + (["Other"] if other else []), list(c5["n"]) + ([other] if other else [])
                    pal = [NAVY, TEAL, BLUE, TEAL2, SLATE, "#B6C0D3"]
                    cd = go.Figure(go.Pie(labels=labels, values=vals, hole=.62, sort=False, marker=dict(colors=pal, line=dict(color="#fff", width=3)),
                                          textinfo="none", hovertemplate="%{label}: %{value:,} (%{percent})<extra></extra>"))
                    cd.add_annotation(text=f"<b>{len(cat)}</b><br><span style='font-size:10px'>categories</span>", showarrow=False,
                                      font=dict(size=18, color=INK, family=FONT))
                    st.plotly_chart(style(cd, h=150), use_container_width=True, config=CFG)
                    st.markdown("<table class='legend' style='width:100%'>" + "".join(
                        f"<tr><td><span class='dot' style='background:{pal[i]}'></span>{short(lab) if len(lab) > 22 else lab}</td><td style='text-align:right'>{v/total:.0%}</td>"
                        f"<td style='text-align:right'><b>{v:,}</b></td></tr>" for i, (lab, v) in enumerate(zip(labels, vals))) + "</table>",
                        unsafe_allow_html=True)

            # ---- bottom row (dark cards)
            r2 = st.columns([1.6, 1, 1.05], gap="medium")
            with r2[0]:
                with st.container(key="dark_compare"):
                    tr = q(f"""SELECT date_trunc('{'year' if flt['year'] is None else 'month'}', d.full_date)::date m, s.sentiment_label sentiment,
                                      count(*) n {BASE} WHERE {W} GROUP BY 1, 2 ORDER BY 1""", P)
                    st.markdown(f'<div class="dt">Compare sentiment <span class="chip">{pct(pos):.0f}% positive</span>'
                                f'<span class="chip" style="color:#FF9AAB;background:rgba(255,122,144,.14)">{pct(neg):.0f}% negative</span></div>'
                                '<div class="ds">positive vs negative over time</div>', unsafe_allow_html=True)
                    fig = go.Figure()
                    for lab in ("positive", "negative"):
                        d = tr[tr.sentiment == lab]
                        fig.add_trace(go.Scatter(x=d["m"], y=d["n"], name=lab, mode="lines+markers", line=dict(color=SENT_DARK[lab], width=2.6, shape="spline"),
                                                 marker=dict(size=5), hovertemplate=f"{lab} %{{x|%Y-%m}}: %{{y:,}}<extra></extra>"))
                    st.plotly_chart(style(fig, dark=True, h=210, legend=True).update_layout(margin=dict(t=30)), use_container_width=True, config=CFG)
            with r2[1]:
                with st.container(key="dark_annual"):
                    yrs = q(f"SELECT d.year y, count(*) n, avg((s.sentiment_label='positive')::int) pr {BASE} WHERE {W} GROUP BY 1 ORDER BY 1 DESC LIMIT 3", P).sort_values("y")
                    st.markdown('<div class="dt">Annual view</div><div class="ds">reviews in the last 3 years</div>', unsafe_allow_html=True)
                    ann = go.Figure()
                    ann.add_trace(go.Bar(x=yrs["y"].astype(str), y=yrs["n"], name="reviews", marker=dict(color=BLUE, cornerradius=4),
                                         hovertemplate="%{x}: %{y:,} reviews<extra></extra>"))
                    ann.add_trace(go.Bar(x=yrs["y"].astype(str), y=yrs["n"] * yrs["pr"], name="positive", marker=dict(color=TEAL2, cornerradius=4),
                                         hovertemplate="%{x}: %{y:,.0f} positive<extra></extra>"))
                    ann.update_layout(barmode="group", bargap=.45)
                    st.plotly_chart(style(ann, dark=True, h=210), use_container_width=True, config=CFG)
            with r2[2]:
                with st.container(key="card_kpis"):
                    st.markdown('<div class="ct">Pipeline health</div><div class="cs">latest processing results</div>', unsafe_allow_html=True)
                    proc = q("SELECT coalesce(sum(silver_records),0) s, coalesce(sum(rejected_records),0) r, coalesce(sum(scored_ok),0) ok, "
                             "coalesce(sum(scored_failed),0) f FROM mart.summary_processing").iloc[0]
                    dq = q("""SELECT count(*) n, coalesce(sum(passed::int),0) p FROM (SELECT DISTINCT ON (stage, check_name) passed
                              FROM dq.check_results ORDER BY stage, check_name, checked_at DESC) x""").iloc[0]
                    k = st.columns(2)
                    for i, (v, l) in enumerate(((fmt(proc.ok), "scored OK"), (f"{int(proc.f)}", "inference failed"),
                                                (f"{int(proc.r)}", "rejected"), (f"{int(dq.p)}/{int(dq.n)}", "DQ checks passed"))):
                        k[i % 2].markdown(f"<div class='kpi' style='margin-bottom:10px'><div class='v'>{v}</div><div class='l'>{l}</div></div>",
                                          unsafe_allow_html=True)

        # ============================================================ PRODUCTS
        elif page == "Products":
            a, b = st.columns(2, gap="medium")
            with a:
                with st.container(key="card_topprod"):
                    top = q(f"""SELECT p.product_name product, s.sentiment_label sentiment, count(*) reviews {BASE} WHERE {W}
                                AND p.product_key IN (SELECT f.product_key {BASE} WHERE {W} GROUP BY 1 ORDER BY count(*) DESC LIMIT 12)
                                GROUP BY 1, 2""", P)
                    order = top.groupby("product")["reviews"].sum().sort_values().index.tolist()
                    fig = go.Figure()
                    for lab in reversed(ORDER):
                        d = top[top.sentiment == lab].set_index("product").reindex(order).fillna(0)
                        fig.add_trace(go.Bar(y=[p[:34] for p in order], x=d["reviews"], name=lab, orientation="h",
                                             marker=dict(color=SENT[lab], cornerradius=4)))
                    fig.update_layout(barmode="stack")
                    st.markdown('<div class="ct">Top products by reviews</div><div class="cs">stacked by sentiment</div>', unsafe_allow_html=True)
                    st.plotly_chart(style(fig, h=430, legend=True).update_layout(margin=dict(t=30)), use_container_width=True, config=CFG)
            with b:
                with st.container(key="card_negprod"):
                    neg_p = q(f"""SELECT p.product_name product, count(*) reviews, avg((s.sentiment_label='negative')::int) rate
                                  {BASE} WHERE {W} GROUP BY 1 HAVING count(*) >= :minr ORDER BY rate DESC, reviews DESC LIMIT 12""",
                              {**P, "minr": min_reviews}).sort_values("rate")
                    fig = go.Figure(go.Bar(y=[p[:34] for p in neg_p["product"]], x=neg_p["rate"], orientation="h",
                                           marker=dict(color=NAVY, cornerradius=4), text=[f"{r:.0%}" for r in neg_p["rate"]],
                                           textposition="outside", customdata=neg_p["reviews"],
                                           hovertemplate="%{y}: %{x:.1%} negative of %{customdata} reviews<extra></extra>"))
                    fig.update_xaxes(tickformat=".0%", range=[0, float(neg_p["rate"].max()) * 1.15])
                    st.markdown(f'<div class="ct">Highest negative rate</div><div class="cs">products with ≥ {min_reviews} reviews</div>', unsafe_allow_html=True)
                    st.plotly_chart(style(fig, h=430), use_container_width=True, config=CFG)
            with st.container(key="card_cattable"):
                st.markdown('<div class="ct">Most problematic categories</div><div class="cs">negative rate per category</div>', unsafe_allow_html=True)
                st.dataframe(q(f"""SELECT c.category_name category, count(*) reviews, sum((s.sentiment_label='negative')::int) negative,
                                          round(avg((s.sentiment_label='negative')::int)::numeric, 3) negative_rate, round(avg(f.rating)::numeric, 2) avg_rating
                                   {BASE} WHERE {W} GROUP BY 1 ORDER BY negative_rate DESC""", P),
                             use_container_width=True, hide_index=True,
                             column_config={"negative_rate": st.column_config.ProgressColumn("negative rate", min_value=0, max_value=1, format="%.2f")})

        # ============================================================ DATA QUALITY
        elif page == "Data Quality":
            proc = q("SELECT * FROM mart.summary_processing ORDER BY ingest_date")
            k = st.columns(4, gap="medium")
            vals = [(int(proc.silver_records.sum()) if not proc.empty else 0, "Silver records"),
                    (int(proc.rejected_records.sum()) if not proc.empty else 0, "Rejected"),
                    (int(proc.scored_ok.sum()) if not proc.empty else 0, "Inference OK"),
                    (int(proc.scored_failed.sum()) if not proc.empty else 0, "Inference failed")]
            for i, (v, l) in enumerate(vals):
                with k[i]:
                    with st.container(key=f"card_dqk{i}"):
                        st.markdown(f"<div class='kpi' style='background:transparent'><div class='v'>{v:,}</div><div class='l'>{l}</div></div>",
                                    unsafe_allow_html=True)
            with st.container(key="card_dq"):
                st.markdown('<div class="ct">Latest data-quality checks</div><div class="cs">bronze · silver · gold · warehouse</div>', unsafe_allow_html=True)
                dq = q("""SELECT DISTINCT ON (stage, check_name) stage, check_name, passed, severity, failed_records, checked_at
                          FROM dq.check_results ORDER BY stage, check_name, checked_at DESC""")
                st.dataframe(dq, use_container_width=True, hide_index=True, height=360)
            with st.container(key="card_runs"):
                st.markdown('<div class="ct">Pipeline runs</div><div class="cs">one row per job execution</div>', unsafe_allow_html=True)
                runs = q("""SELECT job_name, run_date, status, rows_in, rows_out, round(duration_sec::numeric, 1) duration_sec,
                                   finished_at FROM dq.pipeline_runs ORDER BY finished_at DESC LIMIT 40""")
                if runs.empty:
                    st.info("No runs logged yet.")
                else:
                    st.dataframe(runs, use_container_width=True, hide_index=True)

        # ============================================================ REVIEWS
        else:
            with st.container(key="card_reviews"):
                st.markdown('<div class="ct">Review explorer</div><div class="cs">latest 200 reviews with AI sentiment</div>', unsafe_allow_html=True)
                sample = q(f"""SELECT d.full_date review_date, p.product_name product, c.category_name category,
                                      s.sentiment_label sentiment, round(f.confidence::numeric, 3) confidence, f.rating,
                                      f.review_title, left(f.review_text, 400) review_text
                               {BASE} WHERE {W} ORDER BY d.full_date DESC LIMIT 200""", P)
                st.dataframe(sample, use_container_width=True, hide_index=True, height=520,
                             column_config={"confidence": st.column_config.ProgressColumn("confidence", min_value=0, max_value=1, format="%.2f")})
            try:
                llm = q("SELECT product, issue_type, complaint, requested_action, llm_model FROM mart.llm_extraction ORDER BY extracted_at DESC LIMIT 100")
                if not llm.empty:
                    with st.container(key="card_llm"):
                        st.markdown('<div class="ct">LLM extraction</div><div class="cs">optional extension · negative reviews</div>', unsafe_allow_html=True)
                        st.dataframe(llm, use_container_width=True, hide_index=True)
            except Exception:  # noqa: BLE001
                pass

source_note = ("PostgreSQL warehouse · refreshes every 60 s" if DATA_MODE == "postgres"
               else f"warehouse snapshot{' of ' + SNAPSHOT_DATE if SNAPSHOT_DATE else ''} · read-only demo")
st.markdown(f"<div class='foot'>{total:,} reviews in selection · {source_note}</div>", unsafe_allow_html=True)
