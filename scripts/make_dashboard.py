"""Generate kibana/dashboard.ndjson (data view + Lens charts + dashboard).

Run `python scripts/make_dashboard.py` after changing a chart; start_stack.sh
imports the file into Kibana via the saved-objects API.
"""

from __future__ import annotations

import json
from pathlib import Path

OUT = Path(__file__).resolve().parent.parent / "kibana" / "dashboard.ndjson"
DATA_VIEW_ID = "reddit-entities-dv"
INDEX = "reddit-entities*"


def terms(field: str, label: str, size: int, order_col: str) -> dict:
    return {
        "label": label, "dataType": "string", "operationType": "terms",
        "sourceField": field, "isBucketed": True,
        "params": {"size": size, "orderBy": {"type": "column", "columnId": order_col},
                   "orderDirection": "desc", "otherBucket": False, "missingBucket": False},
    }


def sum_count(label: str = "Mentions") -> dict:
    return {"label": label, "dataType": "number", "operationType": "sum",
            "sourceField": "count", "isBucketed": False, "params": {"emptyAsNull": True},
            "customLabel": True}


def unique(field: str, label: str) -> dict:
    return {"label": label, "dataType": "number", "operationType": "unique_count",
            "sourceField": field, "isBucketed": False, "customLabel": True}


def lens(vid: str, title: str, vis_type: str, columns: dict, visualization: dict,
         query: str = "") -> dict:
    return {
        "type": "lens", "id": vid,
        "attributes": {
            "title": title,
            "visualizationType": vis_type,
            "state": {
                "datasourceStates": {"formBased": {"layers": {"layer1": {
                    "columns": columns, "columnOrder": list(columns), "incompleteColumns": {},
                }}}},
                "visualization": visualization,
                "query": {"query": query, "language": "kuery"},
                "filters": [],
                "internalReferences": [],
                "adHocDataViews": {},
            },
        },
        "references": [{"type": "index-pattern", "id": DATA_VIEW_ID,
                        "name": "indexpattern-datasource-layer-layer1"}],
    }


def bar(vid: str, title: str, query: str = "", size: int = 15) -> dict:
    cols = {"entity": terms("entity", "Entity", size, "mentions"), "mentions": sum_count()}
    vis = {
        "legend": {"isVisible": False, "position": "right"},
        "valueLabels": "show",
        "preferredSeriesType": "bar_horizontal",
        "axisTitlesVisibilitySettings": {"x": False, "yLeft": False, "yRight": False},
        "layers": [{"layerId": "layer1", "layerType": "data", "seriesType": "bar_horizontal",
                    "xAccessor": "entity", "accessors": ["mentions"], "position": "top",
                    "showGridlines": False}],
    }
    return lens(vid, title, "lnsXY", cols, vis, query)


def metric(vid: str, title: str, col: dict) -> dict:
    vis = {"layerId": "layer1", "layerType": "data", "metricAccessor": "m"}
    return lens(vid, title, "lnsMetric", {"m": col}, vis)


def donut(vid: str, title: str, field: str, label: str) -> dict:
    cols = {"group": terms(field, label, 10, "mentions"), "mentions": sum_count()}
    vis = {"shape": "donut", "layers": [{
        "layerId": "layer1", "layerType": "data", "primaryGroups": ["group"],
        "metrics": ["mentions"], "numberDisplay": "percent", "categoryDisplay": "default",
        "legendDisplay": "default", "nestedLegend": False,
    }]}
    return lens(vid, title, "lnsPie", cols, vis)


def table(vid: str, title: str) -> dict:
    cols = {
        "subreddit": terms("subreddit", "Subreddit", 5, "mentions"),
        "label": terms("label", "Type", 10, "mentions"),
        "entity": terms("entity", "Entity", 10, "mentions"),
        "mentions": sum_count(),
    }
    vis = {"layerId": "layer1", "layerType": "data",
           "columns": [{"columnId": c} for c in cols]}
    return lens(vid, title, "lnsDatatable", cols, vis)


def main() -> None:
    data_view = {
        "type": "index-pattern", "id": DATA_VIEW_ID,
        "attributes": {"title": INDEX, "name": "Reddit entities"},  # no time field: counts are cumulative
        "references": [],
    }
    # (object, x, y, w, h)
    layout = [
        (metric("ner-total-mentions", "Entity mentions", sum_count("Total mentions")), 0, 0, 12, 7),
        (metric("ner-unique-entities", "Unique entities", unique("entity_key", "Unique entities")), 12, 0, 12, 7),
        (metric("ner-subreddits", "Subreddits", unique("subreddit", "Subreddits")), 24, 0, 12, 7),
        (donut("ner-by-type", "Mentions by entity type", "label", "Entity type"), 36, 0, 12, 15),
        (bar("ner-top-all", "Top 20 named entities", size=20), 0, 7, 36, 23),
        (donut("ner-by-subreddit", "Mentions by subreddit", "subreddit", "Subreddit"), 36, 15, 12, 15),
        (bar("ner-top-people", "Top people", 'label : "PERSON"', 10), 0, 30, 16, 16),
        (bar("ner-top-orgs", "Top organizations", 'label : "ORG"', 10), 16, 30, 16, 16),
        (bar("ner-top-places", "Top places & nationalities",
             'label : "GPE" or label : "NORP" or label : "LOC"', 10), 32, 30, 16, 16),
        (table("ner-table", "Top entities per subreddit and type"), 0, 46, 48, 18),
    ]

    panels, refs = [], []
    for i, (obj, x, y, w, h) in enumerate(layout):
        pid = f"p{i}"
        panels.append({"type": "lens", "panelIndex": pid, "panelRefName": f"panel_{pid}",
                       "gridData": {"x": x, "y": y, "w": w, "h": h, "i": pid},
                       # metric tiles already show their label, so hide the panel title
                       "embeddableConfig": {"enhancements": {},
                                            "hidePanelTitles": obj["attributes"]["visualizationType"] == "lnsMetric"}})
        refs.append({"name": f"{pid}:panel_{pid}", "type": "lens", "id": obj["id"]})

    dashboard = {
        "type": "dashboard", "id": "reddit-ner-dashboard",
        "attributes": {
            "title": "Reddit Named-Entity Trends",
            "description": "Named entities extracted from live Reddit comments (Kafka -> Spark + spaCy -> ELK)",
            "panelsJSON": json.dumps(panels),
            "optionsJSON": json.dumps({"useMargins": True, "syncColors": True, "hidePanelTitles": False}),
            "timeRestore": False,
            "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps(
                {"query": {"query": "", "language": "kuery"}, "filter": []})},
        },
        "references": refs,
    }

    objects = [data_view, *(o for o, *_ in layout), dashboard]
    # Tell Kibana which format the objects are in, so it only runs newer migrations.
    for o in objects:
        o["coreMigrationVersion"] = "8.8.0"
        o["typeMigrationVersion"] = {"lens": "8.9.0", "dashboard": "8.9.0"}.get(o["type"], "8.0.0")
    OUT.parent.mkdir(exist_ok=True)
    OUT.write_text("".join(json.dumps(o) + "\n" for o in objects))
    print(f"wrote {len(objects)} saved objects to {OUT}")


if __name__ == "__main__":
    main()
