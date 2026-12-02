"""Generate the Power BI Project (PBIP) for the Customer Feedback star schema.

Writes powerbi/CustomerFeedback.pbip + CustomerFeedback.SemanticModel (model.bim, TMSL)
+ CustomerFeedback.Report (report.json). Open the .pbip in Power BI Desktop, refresh
(credentials: the PostgreSQL user/password from .env), then File > Save As .pbix.

The semantic model imports the five dw tables from PostgreSQL (localhost:5432/feedback),
defines the star relationships (fact -> 4 dimensions, single direction, many-to-one) and
the DAX measures. The report has two pages (Overview, Products & Categories).

    python powerbi/build_pbip.py [--server localhost:5432] [--database feedback]
"""
from __future__ import annotations

import argparse
import json
import uuid
from pathlib import Path

HERE = Path(__file__).resolve().parent
NAME = "CustomerFeedback"

TABLES = {
    "fact_customer_feedback": [
        ("feedback_id", "string"), ("product_key", "int64"), ("date_key", "int64"), ("category_key", "int64"),
        ("sentiment_key", "int64"), ("source", "string"), ("source_record_id", "string"), ("rating", "int64"),
        ("confidence", "double"), ("prob_neg", "double"), ("prob_neu", "double"), ("prob_pos", "double"),
        ("model_name", "string"), ("processed_at", "dateTime"), ("batch_id", "string"), ("ingest_date", "dateTime"),
        ("verified_purchase", "boolean"), ("helpful_vote", "int64"), ("text_length", "int64"),
        ("review_title", "string"), ("review_text", "string"),
    ],
    "dim_product": [("product_key", "int64"), ("product_id", "string"), ("product_name", "string"),
                    ("brand", "string"), ("category_name", "string"), ("average_rating", "double"),
                    ("rating_number", "int64"), ("price", "double")],
    "dim_date": [("date_key", "int64"), ("full_date", "dateTime"), ("day", "int64"), ("month", "int64"),
                 ("month_name", "string"), ("quarter", "int64"), ("year", "int64"), ("day_of_week", "int64"),
                 ("day_name", "string"), ("is_weekend", "boolean"), ("year_month", "string")],
    "dim_category": [("category_key", "int64"), ("category_id", "string"), ("category_name", "string"),
                     ("parent_category", "string")],
    "dim_sentiment": [("sentiment_key", "int64"), ("sentiment_label", "string"), ("sort_order", "int64")],
}
HIDDEN = {"product_key", "date_key", "category_key", "sentiment_key", "sort_order"}
FMT = {"confidence": "0.0%", "prob_neg": "0.0%", "prob_neu": "0.0%", "prob_pos": "0.0%"}

F = "fact_customer_feedback"
MEASURES = [
    ("Total Reviews", f"COUNTROWS('{F}')", "#,0"),
    ("Positive Reviews", f"CALCULATE([Total Reviews], KEEPFILTERS(dim_sentiment[sentiment_label] = \"positive\"))", "#,0"),
    ("Negative Reviews", f"CALCULATE([Total Reviews], KEEPFILTERS(dim_sentiment[sentiment_label] = \"negative\"))", "#,0"),
    ("Neutral Reviews", f"CALCULATE([Total Reviews], KEEPFILTERS(dim_sentiment[sentiment_label] = \"neutral\"))", "#,0"),
    ("All Sentiment Reviews", "CALCULATE([Total Reviews], REMOVEFILTERS(dim_sentiment))", "#,0"),
    ("Positive %", "DIVIDE([Positive Reviews], [All Sentiment Reviews])", "0.0%"),
    ("Negative %", "DIVIDE([Negative Reviews], [All Sentiment Reviews])", "0.0%"),
    ("Neutral %", "DIVIDE([Neutral Reviews], [All Sentiment Reviews])", "0.0%"),
    ("Average Rating", f"AVERAGE('{F}'[rating])", "0.00"),
    ("Average Confidence", f"AVERAGE('{F}'[confidence])", "0.0%"),
    ("Negative Rate (min 10 reviews)", "IF([All Sentiment Reviews] >= 10, [Negative %])", "0.0%"),
]
RELATIONSHIPS = [("product_key", "dim_product"), ("date_key", "dim_date"),
                 ("category_key", "dim_category"), ("sentiment_key", "dim_sentiment")]


def m_query(server: str, database: str, table: str) -> str:
    return (f'let\n    Source = PostgreSQL.Database("{server}", "{database}"),\n'
            f'    Data = Source{{[Schema="dw",Item="{table}"]}}[Data]\nin\n    Data')


def build_model(server: str, database: str) -> dict:
    tables = []
    for table, cols in TABLES.items():
        t = {
            "name": table,
            "columns": [
                {k: v for k, v in {
                    "name": c, "dataType": dt, "sourceColumn": c,
                    "isHidden": True if c in HIDDEN else None,
                    "formatString": FMT.get(c) or ("Short Date" if c in ("full_date", "ingest_date") else None),
                    "summarizeBy": "none" if dt in ("int64", "double") and c not in ("rating", "helpful_vote") else None,
                    "sortByColumn": "month" if (table, c) == ("dim_date", "month_name") else
                                    "day_of_week" if (table, c) == ("dim_date", "day_name") else
                                    "sort_order" if (table, c) == ("dim_sentiment", "sentiment_label") else None,
                }.items() if v is not None}
                for c, dt in cols
            ],
            "partitions": [{"name": f"{table}-partition", "mode": "import",
                            "source": {"type": "m", "expression": m_query(server, database, table).split("\n")}}],
        }
        if table == F:
            t["measures"] = [{"name": n, "expression": e, "formatString": fmt} for n, e, fmt in MEASURES]
        if table == "dim_date":
            t["dataCategory"] = "Time"
            for c in t["columns"]:
                if c["name"] == "full_date":
                    c["isKey"] = True
        tables.append(t)
    return {
        "compatibilityLevel": 1567,
        "model": {
            "culture": "en-US",
            "defaultPowerBIDataSourceVersion": "powerBI_V3",
            "sourceQueryCulture": "en-US",
            "tables": tables,
            "relationships": [
                {"name": f"rel_{dim}", "fromTable": F, "fromColumn": col, "toTable": dim, "toColumn": col}
                for col, dim in RELATIONSHIPS
            ],
            "annotations": [{"name": "PBI_QueryOrder", "value": json.dumps(list(TABLES))},
                            {"name": "__PBI_TimeIntelligenceEnabled", "value": "0"}],
        },
    }



# ----------------------------------------------------------------------------- design (same palette as the Streamlit app)
NAVY, NAVY2, INK = "#1E2A4A", "#2A3A63", "#1B2440"
TEAL, TEAL2, BLUE, SLATE, NEU = "#1FB5C6", "#4FD8E0", "#3B82C4", "#3C4A6E", "#5B6B95"
PAGE_BG, OUTSPACE, MUTED = "#C9D2E1", "#8A98B2", "#8A94A8"
THEME_NAME = "AwsFeedbackTheme"
LOGO_NAME = "aws_logo.png"


def build_theme() -> dict:
    """Power BI custom theme: sentiment colours follow sort_order (negative, neutral, positive)."""
    white = {"solid": {"color": "#FFFFFF"}}
    return {
        "name": THEME_NAME,
        "dataColors": [NAVY, NEU, TEAL, BLUE, TEAL2, SLATE, "#B6C0D3", "#7FA7D9"],
        "background": "#FFFFFF", "foreground": INK, "tableAccent": TEAL,
        "good": TEAL, "neutral": NEU, "bad": NAVY,
        "textClasses": {
            "callout": {"fontSize": 24, "fontFace": "Segoe UI Semibold", "color": INK},
            "title": {"fontSize": 12, "fontFace": "Segoe UI Semibold", "color": INK},
            "header": {"fontSize": 12, "fontFace": "Segoe UI Semibold", "color": INK},
            "label": {"fontSize": 10, "fontFace": "Segoe UI", "color": MUTED},
        },
        "visualStyles": {
            "*": {"*": {
                "background": [{"show": True, "color": white, "transparency": 0}],
                "border": [{"show": True, "color": white, "radius": 16}],
                "dropShadow": [{"show": True, "color": {"solid": {"color": NAVY}}, "transparency": 82,
                                "position": "Outer", "preset": "Custom", "shadowSpread": 1, "shadowBlur": 12,
                                "angle": 90, "shadowDistance": 4}],
                "title": [{"show": True, "fontColor": {"solid": {"color": INK}}, "fontSize": 12, "bold": True}],
                "padding": [{"top": 10, "bottom": 8, "left": 12, "right": 12}],
            }},
            "page": {"*": {
                "background": [{"color": {"solid": {"color": PAGE_BG}}, "transparency": 0}],
                "outspace": [{"color": {"solid": {"color": OUTSPACE}}, "transparency": 0}],
            }},
        },
    }


def write_logo(path: Path) -> None:
    """AWS-style wordmark (white 'aws' + orange smile) on a transparent background."""
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from matplotlib.patches import Arc, FancyArrowPatch  # noqa: F401

    fig = plt.figure(figsize=(2.4, 1.44), dpi=100)
    ax = fig.add_axes([0, 0, 1, 1])
    ax.set_xlim(0, 120); ax.set_ylim(0, 72); ax.axis("off")
    ax.text(60, 40, "aws", ha="center", va="center", fontsize=44, fontweight="bold", color="white", family="DejaVu Sans")
    ax.add_patch(Arc((60, 30), 92, 34, theta1=200, theta2=340, lw=5, color="#FF9900"))
    ax.plot([96, 105, 99], [21, 25, 31], color="#FF9900", lw=5, solid_capstyle="round", solid_joinstyle="round")
    fig.savefig(path, transparent=True)
    plt.close(fig)


# ----------------------------------------------------------------------------- report
ALIAS = {F: "f", "dim_product": "p", "dim_date": "d", "dim_category": "c", "dim_sentiment": "s"}


def field(kind: str, table: str, prop: str) -> tuple[dict, str]:
    ref = {"Expression": {"SourceRef": {"Source": ALIAS[table]}}, "Property": prop}
    return {kind: ref, "Name": f"{table}.{prop}"}, f"{table}.{prop}"


def lit(v):
    return {"expr": {"Literal": {"Value": v}}}


def color(c):
    return {"solid": {"color": lit(f"'{c}'")}}


def container_style(title: str | None, dark: bool, slicer: bool = False) -> dict:
    bg = NAVY if dark else "#FFFFFF"
    vc = {
        "background": [{"properties": {"show": lit("true"), "color": color(bg), "transparency": lit("0D")}}],
        "border": [{"properties": {"show": lit("true"), "color": color(bg), "radius": lit("16D")}}],
        "dropShadow": [{"properties": {"show": lit("true"), "color": color(NAVY), "transparency": lit("82D"),
                                       "position": lit("'Outer'"), "preset": lit("'Custom'"), "shadowBlur": lit("12D"),
                                       "shadowDistance": lit("4D"), "angle": lit("90D")}}],
        "padding": [{"properties": {"top": lit("10D"), "bottom": lit("8D"), "left": lit("12D"), "right": lit("12D")}}],
    }
    if title:
        vc["title"] = [{"properties": {"show": lit("true"), "text": lit(f"'{title}'"), "bold": lit("true"),
                                       "fontSize": lit("12D"), "fontColor": color("#FFFFFF" if dark else INK)}}]
    return vc


SENT_COLORS = {"positive": TEAL, "neutral": NEU, "negative": NAVY}


def sentiment_colors(dark: bool = False) -> list:
    """Per-category dataPoint colours keyed on dim_sentiment[sentiment_label]."""
    pal = dict(SENT_COLORS, negative="#FF7A90", positive=TEAL2) if dark else SENT_COLORS
    out = []
    for label, c in pal.items():
        out.append({"properties": {"fill": color(c)}, "selector": {"data": [{"scopeId": {"Comparison": {
            "ComparisonKind": 0,
            "Left": {"Column": {"Expression": {"SourceRef": {"Entity": "dim_sentiment"}}, "Property": "sentiment_label"}},
            "Right": {"Literal": {"Value": f"\u0027{label}\u0027"}}}}}]}})
    return out


def dark_objects(vtype: str) -> dict:
    """White labels/axes/legend for charts on a navy card."""
    w = color("#DCE4F5")
    obj = {"legend": [{"properties": {"labelColor": w}}]}
    if vtype == "card":
        return {"labels": [{"properties": {"color": color("#FFFFFF"), "fontSize": lit("20D")}}],
                "categoryLabels": [{"properties": {"show": lit("false")}}]}
    obj["categoryAxis"] = [{"properties": {"labelColor": w}}]
    obj["valueAxis"] = [{"properties": {"labelColor": w, "gridlineColor": color("#3C4A6E")}}]
    return obj


PRETTY = {"sentiment_label": "Sentiment", "product_name": "Product", "category_name": "Category", "year": "Year",
          "full_date": "Review date", "Total Reviews": "Reviews", "Negative %": "Negative rate",
          "Negative Rate (min 10 reviews)": "Negative rate", "Negative Reviews": "Negative", "Average Rating": "Avg rating"}


def merge_objects(*dicts) -> dict:
    """Merge Power BI object dicts; properties of the first (unselected) entry are combined."""
    out: dict = {}
    for d in dicts:
        for key, entries in (d or {}).items():
            if key not in out:
                out[key] = [dict(e) for e in entries]
                continue
            base = out[key][0]
            base["properties"] = {**base.get("properties", {}), **entries[0].get("properties", {})}
    return out


def default_objects(vtype: str) -> dict:
    """Readable defaults: no raw field names as axis/legend titles, tidy labels."""
    off = lit("false")
    if vtype == "slicer":
        return {"header": [{"properties": {"show": off}}]}
    if vtype in ("card", "tableEx"):
        return {}
    if vtype == "donutChart":
        return {"legend": [{"properties": {"showTitle": off, "position": lit("'Bottom'")}}],
                "labels": [{"properties": {"labelStyle": lit("'Percent of total'")}}]}
    return {"legend": [{"properties": {"showTitle": off, "position": lit("'Top'")}}],
            "categoryAxis": [{"properties": {"showAxisTitle": off}}],
            "valueAxis": [{"properties": {"showAxisTitle": off}}]}


def visual(vtype: str, x, y, w, h, roles: dict, title: str | None = None, order_by=None, objects=None, z=0,
           dark=False, colors_by_sentiment=False):
    """roles: {"Category": [("col"|"m", table, prop)], ...}"""
    select, projections, used = [], {}, set()
    for role, items in roles.items():
        projections[role] = []
        for kind, table, prop in items:
            sel, ref = field("Column" if kind == "col" else "Measure", table, prop)
            if ref not in {s["Name"] for s in select}:
                select.append(sel)
            projections[role].append({"queryRef": ref, **({"active": True} if role == "Category" else {})})
            used.add(table)
    query = {"Version": 2, "From": [{"Name": ALIAS[t], "Entity": t, "Type": 0} for t in sorted(used)], "Select": select}
    if order_by:
        kind, table, prop, direction = order_by
        query["OrderBy"] = [{"Direction": direction, "Expression": {("Column" if kind == "col" else "Measure"): {
            "Expression": {"SourceRef": {"Source": ALIAS[table]}}, "Property": prop}}}]
        if table not in used:
            query["From"].append({"Name": ALIAS[table], "Entity": table, "Type": 0})
    sv = {"visualType": vtype, "projections": projections, "prototypeQuery": query, "drillFilterOtherVisuals": True,
          "columnProperties": {s["Name"]: {"displayName": PRETTY[s["Name"].split(".", 1)[1]]}
                               for s in select if s["Name"].split(".", 1)[1] in PRETTY}}
    objs = merge_objects(default_objects(vtype), objects, dark_objects(vtype) if dark else None)
    if colors_by_sentiment:
        objs["dataPoint"] = sentiment_colors(dark)
    if objs:
        sv["objects"] = objs
    sv["vcObjects"] = container_style(title, dark, vtype == "slicer")
    cfg = {"name": uuid.uuid4().hex[:20], "layouts": [{"id": 0, "position": {"x": x, "y": y, "z": z, "width": w, "height": h}}],
           "singleVisual": sv}
    return {"x": x, "y": y, "z": z, "width": w, "height": h, "config": json.dumps(cfg), "filters": "[]"}


def header(title: str, subtitle: str) -> list:
    """Navy top bar (textbox with navy background) + AWS logo image."""
    runs = [{"textRuns": [{"value": title, "textStyle": {"fontSize": "16pt", "fontWeight": "bold", "color": "#FFFFFF"}}]},
            {"textRuns": [{"value": subtitle, "textStyle": {"fontSize": "9pt", "color": "#AFC0DE"}}]}]
    bar = {"name": uuid.uuid4().hex[:20], "layouts": [{"id": 0, "position": {"x": 0, "y": 0, "z": 0, "width": 1280, "height": 64}}],
           "singleVisual": {"visualType": "textbox", "drillFilterOtherVisuals": True,
                            "objects": {"general": [{"properties": {"paragraphs": runs}}]},
                            "vcObjects": {"background": [{"properties": {"show": lit("true"), "color": color(NAVY), "transparency": lit("0D")}}],
                                          "border": [{"properties": {"show": lit("false")}}],
                                          "dropShadow": [{"properties": {"show": lit("false")}}],
                                          "padding": [{"properties": {"top": lit("8D"), "left": lit("104D")}}]}}}
    logo = {"name": uuid.uuid4().hex[:20], "layouts": [{"id": 0, "position": {"x": 22, "y": 8, "z": 10, "width": 80, "height": 48}}],
            "singleVisual": {"visualType": "image", "drillFilterOtherVisuals": True,
                             "objects": {"general": [{"properties": {"imageUrl": {"expr": {"ResourcePackageItem": {
                                 "PackageName": "RegisteredResources", "PackageType": 1, "ItemName": LOGO_NAME}}}}}],
                                         "imageScaling": [{"properties": {"imageScalingType": lit("'Fit'")}}]},
                             "vcObjects": {"background": [{"properties": {"show": lit("false")}}],
                                           "border": [{"properties": {"show": lit("false")}}],
                                           "dropShadow": [{"properties": {"show": lit("false")}}],
                                           "padding": [{"properties": {"top": lit("0D"), "bottom": lit("0D"), "left": lit("0D"), "right": lit("0D")}}]}}}
    return [{"x": 0, "y": 0, "z": 0, "width": 1280, "height": 64, "config": json.dumps(bar), "filters": "[]"},
            {"x": 22, "y": 8, "z": 10, "width": 80, "height": 48, "config": json.dumps(logo), "filters": "[]"}]


def slicers(y):
    dropdown = {"data": [{"properties": {"mode": lit("'Dropdown'")}}]}
    return [
        visual("slicer", 20, y, 300, 80, {"Values": [("col", "dim_date", "year")]}, "Year", objects=dropdown),
        visual("slicer", 335, y, 300, 80, {"Values": [("col", "dim_product", "product_name")]}, "Product", objects=dropdown),
        visual("slicer", 650, y, 300, 80, {"Values": [("col", "dim_category", "category_name")]}, "Category", objects=dropdown),
        visual("slicer", 965, y, 295, 80, {"Values": [("col", "dim_sentiment", "sentiment_label")]}, "Sentiment", objects=dropdown),
    ]


def card(x, y, measure, title, w=150, dark=False):
    objs = {"categoryLabels": [{"properties": {"show": lit("false")}}],
            "labels": [{"properties": {"fontSize": lit("20D")}}]}
    return visual("card", x, y, w, 92, {"Values": [("m", F, measure)]}, title, dark=dark, objects=objs)


def build_report() -> dict:
    sent = ("col", "dim_sentiment", "sentiment_label")
    total = ("m", F, "Total Reviews")
    sub = "Amazon Reviews 2023 · Magazine Subscriptions · sentiment by cardiffnlp RoBERTa"
    p1 = header("Customer Feedback Analytics", sub) + slicers(76)
    kpis = [("Total Reviews", "Total reviews"), ("Positive Reviews", "Positive"), ("Negative Reviews", "Negative"),
            ("Neutral Reviews", "Neutral"), ("Positive %", "Positive %"), ("Negative %", "Negative %"),
            ("Neutral %", "Neutral %"), ("Average Rating", "Avg rating"), ("Average Confidence", "Confidence")]
    for i, (m, t) in enumerate(kpis):
        p1.append(card(20 + i * 139, 168, m, t, w=131, dark=(i == 0)))
    p1 += [
        visual("donutChart", 20, 274, 400, 430, {"Category": [sent], "Y": [total]}, "Sentiment distribution",
               colors_by_sentiment=True),
        visual("lineChart", 435, 274, 825, 430,
               {"Category": [("col", "dim_date", "year")], "Y": [total], "Series": [sent]},
               "Compare sentiment over time (review year)", order_by=("col", "dim_date", "year", 1), dark=True,
               colors_by_sentiment=True),
    ]
    p2 = header("Products & Categories", sub) + slicers(76)
    p2 += [
        visual("barChart", 20, 168, 610, 258, {"Category": [("col", "dim_category", "category_name")], "Y": [total], "Series": [sent]},
               "Reviews by category", order_by=("m", F, "Total Reviews", 2), colors_by_sentiment=True),
        visual("clusteredBarChart", 650, 168, 610, 258, {"Category": [("col", "dim_category", "category_name")],
               "Y": [("m", F, "Negative %")]}, "Categories with the highest negative review rate",
               order_by=("m", F, "Negative %", 2),
               objects={"dataPoint": [{"properties": {"fill": color(TEAL)}}]}),
        visual("barChart", 20, 436, 610, 268, {"Category": [("col", "dim_product", "product_name")], "Y": [total], "Series": [sent]},
               "Reviews by product (top products)", order_by=("m", F, "Total Reviews", 2), dark=True,
               colors_by_sentiment=True),
        visual("tableEx", 650, 436, 610, 268, {"Values": [("col", "dim_product", "product_name"),
               ("m", F, "Negative Rate (min 10 reviews)"), ("m", F, "Negative Reviews"), ("m", F, "Total Reviews"),
               ("m", F, "Average Rating")]}, "Products with the highest negative review rate (>= 10 reviews)",
               order_by=("m", F, "Negative Rate (min 10 reviews)", 2),
               objects={"columnWidth": [
                   {"properties": {"value": lit(f"{w}D")}, "selector": {"metadata": m}}
                   for m, w in (("dim_product.product_name", 230), (f"{F}.Negative Rate (min 10 reviews)", 88),
                                (f"{F}.Negative Reviews", 76), (f"{F}.Total Reviews", 76), (f"{F}.Average Rating", 80))]}),
    ]
    page_cfg = json.dumps({"objects": {
        "background": [{"properties": {"color": color(PAGE_BG), "transparency": lit("0D")}}],
        "outspace": [{"properties": {"color": color(OUTSPACE), "transparency": lit("0D")}}]}})
    sections = []
    for i, (disp, vcs) in enumerate((("Overview", p1), ("Products & Categories", p2))):
        sections.append({"name": f"ReportSection{i}", "displayName": disp, "displayOption": 1, "width": 1280,
                         "height": 720, "config": page_cfg, "filters": "[]", "ordinal": i, "visualContainers": vcs})
    config = {"version": "5.43",
              "themeCollection": {"baseTheme": {"name": "CY24SU06", "version": "5.55", "type": 2},
                                  "customTheme": {"name": THEME_NAME, "version": "5.55", "type": 1}},
              "activeSectionIndex": 0, "defaultDrillFilterOtherVisuals": True,
              "settings": {"useStylableVisualContainerHeader": True, "exportDataMode": 1}}
    return {"config": json.dumps(config), "layoutOptimization": 0, "sections": sections, "filters": "[]",
            "resourcePackages": [
                {"resourcePackage": {"name": "SharedResources", "type": 2, "items": [
                    {"type": 202, "path": "BaseThemes/CY24SU06.json", "name": "CY24SU06"}], "disabled": False}},
                {"resourcePackage": {"name": "RegisteredResources", "type": 1, "items": [
                    {"type": 202, "path": f"{THEME_NAME}.json", "name": THEME_NAME},
                    {"type": 100, "path": LOGO_NAME, "name": LOGO_NAME}], "disabled": False}}]}


def write_resources(report_dir: Path) -> None:
    res = report_dir / "StaticResources" / "RegisteredResources"
    res.mkdir(parents=True, exist_ok=True)
    (res / f"{THEME_NAME}.json").write_text(json.dumps(build_theme(), indent=2), encoding="utf-8")
    write_logo(res / LOGO_NAME)
    # standalone copy so the theme can also be applied by hand: View > Themes > Browse for themes
    (HERE / f"{THEME_NAME}.json").write_text(json.dumps(build_theme(), indent=2), encoding="utf-8")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--server", default="localhost:5432")
    ap.add_argument("--database", default="feedback")
    args = ap.parse_args()
    sm, rp = HERE / f"{NAME}.SemanticModel", HERE / f"{NAME}.Report"
    sm.mkdir(exist_ok=True)
    rp.mkdir(exist_ok=True)
    (sm / "model.bim").write_text(json.dumps(build_model(args.server, args.database), indent=2), encoding="utf-8")
    (sm / "definition.pbism").write_text(json.dumps({"version": "4.0", "settings": {}}, indent=2), encoding="utf-8")
    (rp / "report.json").write_text(json.dumps(build_report(), indent=2), encoding="utf-8")
    write_resources(rp)
    (rp / "definition.pbir").write_text(json.dumps({"version": "4.0", "datasetReference": {
        "byPath": {"path": f"../{NAME}.SemanticModel"}}}, indent=2), encoding="utf-8")
    (HERE / f"{NAME}.pbip").write_text(json.dumps({"version": "1.0", "artifacts": [
        {"report": {"path": f"{NAME}.Report"}}], "settings": {"enableAutoRecovery": True}}, indent=2), encoding="utf-8")
    print("PBIP written to", HERE)


if __name__ == "__main__":
    main()
