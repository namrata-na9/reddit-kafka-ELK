"""Print the most-mentioned named entities straight from Elasticsearch.

    python scripts/top_entities.py               # top 20 overall
    python scripts/top_entities.py --label PERSON --size 10
    python scripts/top_entities.py --subreddit worldnews
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

import requests

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))
import config  # noqa: E402  (loads .env)
import os  # noqa: E402


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--size", type=int, default=20)
    p.add_argument("--label", help="Entity type, e.g. PERSON, ORG, GPE")
    p.add_argument("--subreddit")
    args = p.parse_args()

    es = os.getenv("ES_HOST", "http://localhost:9200")
    index = os.getenv("ES_INDEX", "reddit-entities")
    filters = [{"term": {k: v}} for k, v in (("label", args.label), ("subreddit", args.subreddit)) if v]
    query = {
        "size": 0,
        "query": {"bool": {"filter": filters}},
        "aggs": {
            "mentions": {"sum": {"field": "count"}},
            "unique": {"cardinality": {"field": "entity_key"}},
            "by_label": {"terms": {"field": "label", "size": 20, "order": {"m": "desc"}},
                         "aggs": {"m": {"sum": {"field": "count"}}}},
            "top": {
                "terms": {"field": "entity_key", "size": args.size, "order": {"m": "desc"}},
                "aggs": {
                    "m": {"sum": {"field": "count"}},
                    "doc": {"top_hits": {"size": 1, "_source": ["entity", "label"],
                                         "sort": [{"count": "desc"}]}},
                },
            },
        },
    }
    resp = requests.post(f"{es}/{index}/_search", json=query, timeout=10)
    resp.raise_for_status()
    aggs = resp.json()["aggregations"]

    print(f"Total entity mentions: {int(aggs['mentions']['value']):,}   "
          f"Unique entities: {aggs['unique']['value']:,}")
    print("By type: " + ", ".join(
        f"{b['key']} {int(b['m']['value'])}" for b in aggs["by_label"]["buckets"]))
    print()
    print(f"{'#':>3}  {'Entity':<30} {'Type':<12} {'Mentions':>8}")
    print(f"{'-' * 3}  {'-' * 30} {'-' * 12} {'-' * 8}")
    for i, b in enumerate(aggs["top"]["buckets"], 1):
        src = b["doc"]["hits"]["hits"][0]["_source"]
        print(f"{i:>3}  {src['entity'][:30]:<30} {src['label']:<12} {int(b['m']['value']):>8}")


if __name__ == "__main__":
    main()
