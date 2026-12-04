from __future__ import annotations

import logging
from dataclasses import dataclass

from elasticsearch import AsyncElasticsearch
from elasticsearch import ConnectionError as ESConnectionError
from elasticsearch import TransportError
from pydantic_settings import BaseSettings, SettingsConfigDict

from nexgen_shared.errors import E003ElasticsearchTimeout
from .kql_dsl import kql_to_dsl
from .schema_linker import SchemaContext

logger = logging.getLogger(__name__)


class ExecutorSettings(BaseSettings):

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    elasticsearch_url: str = "http://localhost:9200"
    elasticsearch_username: str = "elastic"
    elasticsearch_password: str = "changeme"
    es_request_timeout: int = 20
    es_max_results_hard_cap: int = 2000


@dataclass
class ExecutorResult:

    hits: list[dict]
    total: int
    timed_out: bool
    shards_failed: int


class ElasticsearchExecutor:

    def __init__(self) -> None:
        self._settings = ExecutorSettings()
        self._client: AsyncElasticsearch | None = None


    async def startup(self) -> None:
        self._client = AsyncElasticsearch(
            self._settings.elasticsearch_url,
            basic_auth=(
                self._settings.elasticsearch_username,
                self._settings.elasticsearch_password,
            ),
            request_timeout=self._settings.es_request_timeout,
        )
        logger.info(
            "ElasticsearchExecutor started. Target: %s",
            self._settings.elasticsearch_url,
        )

    async def shutdown(self) -> None:
        if self._client is not None:
            await self._client.close()
            logger.info("ElasticsearchExecutor shut down cleanly.")


    async def execute(
        self,
        kql: str,
        schema_ctx: SchemaContext,
        max_results: int,
        time_range: tuple[str, str] | None = None,
    ) -> ExecutorResult:
        if self._client is None:
            raise RuntimeError(
                "ElasticsearchExecutor.startup() must be called before execute()."
            )

        capped_size = min(max_results, self._settings.es_max_results_hard_cap)

        text_fields = {f.name for f in schema_ctx.relevant_fields if f.es_type in ("text", "match_only_text")}
        dsl = kql_to_dsl(kql, text_fields)
        query = dsl["query"]
        if time_range and "@timestamp" not in kql:
            query = {"bool": {"must": [query], "filter": [
                {"range": {"@timestamp": {"gte": time_range[0], "lte": time_range[1]}}}
            ]}}
        logger.debug("KQL: %s -> %s", kql, query)

        indices = schema_ctx.selected_indices
        index_target = ",".join(indices) if indices else "*"

        try:
            response = await self._client.search(
                index=index_target,
                query=query,
                size=capped_size,
                source=True,
                sort=[{"@timestamp": {"order": "asc", "unmapped_type": "date"}}],
                ignore_unavailable=True,
                allow_no_indices=True,
            )
        except ESConnectionError as exc:
            raise E003ElasticsearchTimeout(
                f"Elasticsearch connection failed during search: {exc}"
            ) from exc
        except TransportError as exc:
            raise E003ElasticsearchTimeout(
                f"Elasticsearch transport error during search: {exc}"
            ) from exc

        hits_container = response.get("hits", {})
        hit_list: list[dict] = [
            hit.get("_source", {})
            for hit in hits_container.get("hits", [])
        ]
        total: int = hits_container.get("total", {}).get("value", 0)
        timed_out: bool = bool(response.get("timed_out", False))
        shards_failed: int = response.get("_shards", {}).get("failed", 0)

        logger.info(
            "ES search complete. index=%s hits=%d total=%d timed_out=%s",
            index_target,
            len(hit_list),
            total,
            timed_out,
        )

        return ExecutorResult(
            hits=hit_list,
            total=total,
            timed_out=timed_out,
            shards_failed=shards_failed,
        )