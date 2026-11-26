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


# ----------------------------------------------------------------------------- report
ALIAS = {F: "f", "dim_product": "p", "dim_date": "d", "dim_category": "c", "dim_sentiment": "s"}


def field(kind: str, table: str, prop: str) -> tuple[dict, str]:
    ref = {"Expression": {"SourceRef": {"Source": ALIAS[table]}}, "Property": prop}
    return {kind: ref, "Name": f"{table}.{prop}"}, f"{table}.{prop}"


def lit(v):
    return {"expr": {"Literal": {"Value": v}}}


def visual(vtype: str, x, y, w, h, roles: dict, title: str | None = None, order_by=None, objects=None, z=0):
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
    sv = {"visualType": vtype, "projections": projections, "prototypeQuery": query, "drillFilterOtherVisuals": True}
    if objects:
        sv["objects"] = objects
    vc = {}
    if title:
        vc["title"] = [{"properties": {"show": lit("true"), "text": lit(f"'{title}'")}}]
    if vtype != "slicer":
        vc["background"] = [{"properties": {"show": lit("true")}}]
        vc["border"] = [{"properties": {"show": lit("true"), "color": {"solid": {"color": lit("'#E3E6EA'")}}, "radius": lit("8D")}}]
    sv["vcObjects"] = vc
    name = uuid.uuid4().hex[:20]
    cfg = {"name": name, "layouts": [{"id": 0, "position": {"x": x, "y": y, "z": z, "width": w, "height": h}}],
           "singleVisual": sv}
    return {"x": x, "y": y, "z": z, "width": w, "height": h, "config": json.dumps(cfg), "filters": "[]"}


def textbox(x, y, w, h, text, size="20pt", bold=True):
    cfg = {"name": uuid.uuid4().hex[:20], "layouts": [{"id": 0, "position": {"x": x, "y": y, "z": 0, "width": w, "height": h}}],
           "singleVisual": {"visualType": "textbox", "drillFilterOtherVisuals": True, "objects": {"general": [{"properties": {
               "paragraphs": [{"textRuns": [{"value": text, "textStyle": {"fontSize": size, "fontWeight": "bold" if bold else "normal"}}]}]}}]}}}
    return {"x": x, "y": y, "z": 0, "width": w, "height": h, "config": json.dumps(cfg), "filters": "[]"}


def slicers(y):
    date_mode = {"data": [{"properties": {"mode": lit("'Between'")}}]}
    dropdown = {"data": [{"properties": {"mode": lit("'Dropdown'")}}]}
    return [
        visual("slicer", 20, y, 300, 70, {"Values": [("col", "dim_date", "full_date")]}, "Review date", objects=date_mode),
        visual("slicer", 335, y, 300, 70, {"Values": [("col", "dim_product", "product_name")]}, "Product", objects=dropdown),
        visual("slicer", 650, y, 300, 70, {"Values": [("col", "dim_category", "category_name")]}, "Category", objects=dropdown),
        visual("slicer", 965, y, 295, 70, {"Values": [("col", "dim_sentiment", "sentiment_label")]}, "Sentiment", objects=dropdown),
    ]


def card(x, y, measure, title, w=150):
    return visual("card", x, y, w, 95, {"Values": [("m", F, measure)]}, title)


def build_report() -> dict:
    sent = ("col", "dim_sentiment", "sentiment_label")
    total = ("m", F, "Total Reviews")
    p1 = [textbox(20, 8, 900, 45, "Customer Feedback Analytics - AI sentiment (cardiffnlp RoBERTa)")]
    p1 += slicers(55)
    kpis = [("Total Reviews", "Total reviews"), ("Positive Reviews", "Positive"), ("Negative Reviews", "Negative"),
            ("Neutral Reviews", "Neutral"), ("Positive %", "Positive %"), ("Negative %", "Negative %"),
            ("Neutral %", "Neutral %"), ("Average Rating", "Avg rating"), ("Average Confidence", "Avg confidence")]
    for i, (m, t) in enumerate(kpis):
        p1.append(card(20 + i * 139, 135, m, t, w=131))
    p1 += [
        visual("donutChart", 20, 240, 400, 470, {"Category": [sent], "Y": [total]}, "Sentiment distribution"),
        visual("lineChart", 435, 240, 825, 470,
               {"Category": [("col", "dim_date", "year")], "Y": [total], "Series": [sent]},
               "Sentiment trend over time (review year)", order_by=("col", "dim_date", "year", 1)),
    ]
    p2 = [textbox(20, 8, 900, 45, "Products & categories")]
    p2 += slicers(55)
    p2 += [
        visual("barChart", 20, 135, 610, 285, {"Category": [("col", "dim_category", "category_name")], "Y": [total], "Series": [sent]},
               "Reviews by category", order_by=("m", F, "Total Reviews", 2)),
        visual("clusteredBarChart", 650, 135, 610, 285, {"Category": [("col", "dim_category", "category_name")],
               "Y": [("m", F, "Negative %")]}, "Categories with the highest negative review rate",
               order_by=("m", F, "Negative %", 2)),
        visual("barChart", 20, 430, 610, 280, {"Category": [("col", "dim_product", "product_name")], "Y": [total], "Series": [sent]},
               "Reviews by product (top products)", order_by=("m", F, "Total Reviews", 2)),
        visual("tableEx", 650, 430, 610, 280, {"Values": [("col", "dim_product", "product_name"),
               ("m", F, "Negative Rate (min 10 reviews)"), ("m", F, "Negative Reviews"), ("m", F, "Total Reviews"),
               ("m", F, "Average Rating")]}, "Products with the highest negative review rate (>= 10 reviews)",
               order_by=("m", F, "Negative Rate (min 10 reviews)", 2)),
    ]
    sections = []
    for i, (disp, vcs) in enumerate((("Overview", p1), ("Products & Categories", p2))):
        sections.append({"name": f"ReportSection{i}", "displayName": disp, "displayOption": 1, "width": 1280,
                         "height": 720, "config": "{}", "filters": "[]", "ordinal": i, "visualContainers": vcs})
    config = {"version": "5.43", "themeCollection": {"baseTheme": {"name": "CY24SU06", "version": "5.55", "type": 2}},
              "activeSectionIndex": 0, "defaultDrillFilterOtherVisuals": True,
              "settings": {"useStylableVisualContainerHeader": True, "exportDataMode": 1}}
    return {"config": json.dumps(config), "layoutOptimization": 0, "sections": sections, "filters": "[]",
            "resourcePackages": [{"resourcePackage": {"name": "SharedResources", "type": 2, "items": [
                {"type": 202, "path": "BaseThemes/CY24SU06.json", "name": "CY24SU06"}], "disabled": False}}]}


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
    (rp / "definition.pbir").write_text(json.dumps({"version": "4.0", "datasetReference": {
        "byPath": {"path": f"../{NAME}.SemanticModel"}}}, indent=2), encoding="utf-8")
    (HERE / f"{NAME}.pbip").write_text(json.dumps({"version": "1.0", "artifacts": [
        {"report": {"path": f"{NAME}.Report"}}], "settings": {"enableAutoRecovery": True}}, indent=2), encoding="utf-8")
    print("PBIP written to", HERE)


if __name__ == "__main__":
    main()
