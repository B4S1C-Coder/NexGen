from __future__ import annotations

import re
from datetime import datetime, timezone

from elasticsearch import AsyncElasticsearch
from elasticsearch.helpers import async_bulk

INDEX_TEMPLATE = {
    "index_patterns": ["*-logs"],
    "priority": 200,
    "template": {
        "settings": {"number_of_shards": 1, "number_of_replicas": 0},
        "mappings": {
            "dynamic_templates": [
                {"strings_as_keyword": {"match_mapping_type": "string", "unmatch": "message",
                                        "mapping": {"type": "keyword", "ignore_above": 512}}}
            ],
            "properties": {
                "@timestamp": {"type": "date"},
                "message": {"type": "text"},
                "service": {"properties": {"name": {"type": "keyword"}}},
                "log": {"properties": {
                    "level": {"type": "keyword"},
                    "logger": {"type": "keyword"},
                    "template": {"type": "keyword", "ignore_above": 1024},
                    "template_id": {"type": "integer"},
                    "anomaly_score": {"type": "float"},
                }},
                "trace": {"properties": {"id": {"type": "keyword"}}},
                "http": {"properties": {"status_code": {"type": "integer"}}},
            },
        },
    },
}


def index_name(service: str) -> str:
    clean = re.sub(r"[^a-z0-9_-]+", "-", service.lower()).strip("-_") or "unknown"
    return f"{clean}-logs"


def nest(record: dict) -> dict:
    out: dict = {}
    for key, value in record.items():
        if key.startswith("@"):
            out[key] = value
            continue
        node = out
        parts = key.split(".")
        for part in parts[:-1]:
            child = node.setdefault(part, {})
            if not isinstance(child, dict):
                child = node[part] = {"value": child}
            node = child
        node[parts[-1]] = value
    return out


class LogStore:
    def __init__(self, url: str, username: str = "", password: str = "") -> None:
        auth = (username, password) if username and password else None
        self.client = AsyncElasticsearch(url, basic_auth=auth, request_timeout=30)
        self._template_ready = False

    async def close(self) -> None:
        await self.client.close()

    async def ping(self) -> bool:
        try:
            return bool(await self.client.ping())
        except Exception:
            return False

    async def ensure_template(self) -> None:
        if not self._template_ready:
            await self.client.indices.put_index_template(name="nexgen-logs", **INDEX_TEMPLATE)
            self._template_ready = True

    async def bulk(self, records: list[dict]) -> dict[str, int]:
        await self.ensure_template()
        counts: dict[str, int] = {}
        actions = []
        for record in records:
            index = index_name(record.get("service.name", "unknown"))
            counts[index] = counts.get(index, 0) + 1
            actions.append({"_index": index, "_source": nest(record)})
        await async_bulk(self.client, actions, refresh="wait_for", chunk_size=1000)
        return counts

    async def timeline(self, minutes: int = 60, bucket: str = "1m", levels: tuple[str, ...] = ()) -> dict:
        query: dict = {"bool": {"filter": [{"range": {"@timestamp": {"gte": f"now-{minutes}m", "lte": "now"}}}]}}
        if levels:
            query["bool"]["filter"].append({"terms": {"log.level": list(levels)}})
        response = await self.client.search(
            index="*-logs", size=0, query=query, ignore_unavailable=True, allow_no_indices=True,
            aggs={"time": {
                "date_histogram": {"field": "@timestamp", "fixed_interval": bucket, "min_doc_count": 0,
                                   "extended_bounds": {"min": f"now-{minutes}m", "max": "now"}},
                "aggs": {"service": {"terms": {"field": "service.name", "size": 50},
                                     "aggs": {"level": {"terms": {"field": "log.level", "size": 10}}}}},
            }},
        )
        buckets = response.get("aggregations", {}).get("time", {}).get("buckets", [])
        times = [b["key_as_string"] for b in buckets]
        series: dict[str, dict[str, list[int]]] = {}
        for i, b in enumerate(buckets):
            for svc in b["service"]["buckets"]:
                entry = series.setdefault(svc["key"], {"total": [0] * len(buckets)})
                entry["total"][i] = svc["doc_count"]
                for lvl in svc["level"]["buckets"]:
                    entry.setdefault(lvl["key"], [0] * len(buckets))[i] = lvl["doc_count"]
        return {"times": times, "series": series}

    async def recent(self, minutes: int = 15, size: int = 200, min_level: tuple[str, ...] = ("WARN", "ERROR", "FATAL")) -> list[dict]:
        response = await self.client.search(
            index="*-logs", size=size, ignore_unavailable=True, allow_no_indices=True,
            query={"bool": {"filter": [
                {"range": {"@timestamp": {"gte": f"now-{minutes}m"}}},
                {"terms": {"log.level": list(min_level)}},
            ]}},
            sort=[{"@timestamp": {"order": "desc", "unmapped_type": "date"}}],
        )
        return [h["_source"] for h in response.get("hits", {}).get("hits", [])]


def utcnow() -> datetime:
    return datetime.now(timezone.utc)
