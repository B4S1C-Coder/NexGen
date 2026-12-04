from __future__ import annotations

import asyncio
import fnmatch
import logging
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

from elasticsearch import AsyncElasticsearch
from elasticsearch import ConnectionError as ESConnectionError
from pydantic_settings import BaseSettings, SettingsConfigDict

from nexgen_shared.errors import E001SchemaLinkingFailure, E003ElasticsearchTimeout

logger = logging.getLogger(__name__)


class SchemaLinkerSettings(BaseSettings):

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    elasticsearch_url: str = "http://localhost:9200"
    elasticsearch_username: str = "elastic"
    elasticsearch_password: str = "changeme"
    es_request_timeout: int = 20
    schema_cache_refresh_interval_seconds: int = 300


@dataclass
class FieldMeta:

    name: str
    es_type: str
    sample_values: list[Any] = field(default_factory=list)
    is_nested: bool = False
    nested_path: str | None = None


@dataclass
class SchemaContext:

    selected_indices: list[str]
    relevant_fields: list[FieldMeta]
    time_field: str = "@timestamp"
    max_result_size: int = 500


class SchemaLinker:

    def __init__(self) -> None:
        self._settings = SchemaLinkerSettings()
        self._client: AsyncElasticsearch | None = None
        self._cache: dict[str, list[FieldMeta]] = {}
        self._last_refreshed: datetime | None = None
        self._refresh_task: asyncio.Task[None] | None = None


    async def startup(self) -> None:
        self._client = AsyncElasticsearch(
            self._settings.elasticsearch_url,
            basic_auth=(
                self._settings.elasticsearch_username,
                self._settings.elasticsearch_password,
            ),
            request_timeout=self._settings.es_request_timeout,
        )
        try:
            await self.refresh_cache()
        except E003ElasticsearchTimeout as exc:
            logger.warning("Elasticsearch not reachable yet, will keep retrying: %s", exc)
        self._refresh_task = asyncio.create_task(self._background_refresh())
        logger.info(
            "SchemaLinker started. Indices in cache: %d", len(self._cache)
        )

    async def shutdown(self) -> None:
        if self._refresh_task is not None:
            self._refresh_task.cancel()
        if self._client is not None:
            await self._client.close()
        logger.info("SchemaLinker shut down cleanly.")


    async def refresh_cache(self) -> None:
        if self._client is None:
            return

        try:
            response = await self._client.indices.get_mapping(index="*")
        except ESConnectionError as exc:
            raise E003ElasticsearchTimeout(
                f"Cannot reach Elasticsearch to refresh schema cache: {exc}"
            ) from exc

        new_cache: dict[str, list[FieldMeta]] = {}

        for index_name, mapping_data in response.items():
            if index_name.startswith("."):
                continue

            properties = (
                mapping_data
                .get("mappings", {})
                .get("properties", {})
            )
            new_cache[index_name] = self._extract_fields(properties)

        self._cache = new_cache
        self._last_refreshed = datetime.now(timezone.utc)
        logger.info(
            "Schema cache refreshed — %d indices loaded.", len(self._cache)
        )

    async def _background_refresh(self) -> None:
        interval = self._settings.schema_cache_refresh_interval_seconds
        while True:
            await asyncio.sleep(interval if self._cache else min(interval, 10))
            try:
                await self.refresh_cache()
            except Exception as exc:  # noqa: BLE001
                logger.warning("Background schema refresh failed: %s", exc)

    def _extract_fields(
        self,
        properties: dict[str, Any],
        parent_path: str = "",
        nested_path: str | None = None,
    ) -> list[FieldMeta]:
        result: list[FieldMeta] = []

        for field_name, field_config in properties.items():
            full_name = (
                f"{parent_path}.{field_name}" if parent_path else field_name
            )
            es_type = field_config.get("type", "object")
            is_nested = es_type == "nested"

            current_nested_path = full_name if is_nested else nested_path

            result.append(
                FieldMeta(
                    name=full_name,
                    es_type=es_type,
                    sample_values=[],
                    is_nested=is_nested,
                    nested_path=current_nested_path if is_nested else nested_path,
                )
            )

            sub_properties = field_config.get("properties", {})
            if sub_properties:
                result.extend(
                    self._extract_fields(
                        sub_properties,
                        parent_path=full_name,
                        nested_path=current_nested_path,
                    )
                )

        return result


    async def link(
        self,
        natural_language: str,
        index_hints: list[str],
        schema_context_from_request: dict[str, Any],
    ) -> SchemaContext:
        if self._needs_refresh(index_hints):
            try:
                await self.refresh_cache()
            except E003ElasticsearchTimeout as exc:
                logger.warning("On-demand schema refresh failed: %s", exc)

        if not self._cache:
            raise E001SchemaLinkingFailure(
                "Schema cache is empty. Elasticsearch may be unreachable "
                "or contain no user-facing indices."
            )

        matched_indices = self._match_indices(index_hints)

        if not matched_indices:
            logger.warning(
                "No index hint matched. Falling back to all %d indices.",
                len(self._cache),
            )
            matched_indices = list(self._cache.keys())

        seen: set[str] = set()
        relevant_fields: list[FieldMeta] = []

        for index_name in matched_indices:
            for fm in self._cache.get(index_name, []):
                if fm.name not in seen:
                    seen.add(fm.name)
                    relevant_fields.append(fm)

        for kf in schema_context_from_request.get("known_fields", []):
            if kf not in seen:
                relevant_fields.append(
                    FieldMeta(name=kf, es_type="keyword", sample_values=[])
                )
                seen.add(kf)

        return SchemaContext(
            selected_indices=matched_indices,
            relevant_fields=relevant_fields,
            time_field="@timestamp",
            max_result_size=500,
        )

    def _needs_refresh(self, index_hints: list[str]) -> bool:
        if self._client is None:
            return False
        recent = self._last_refreshed and (datetime.now(timezone.utc) - self._last_refreshed).total_seconds() < 15
        if recent:
            return False
        return not self._cache or (bool(index_hints) and not self._match_indices(index_hints))

    def _match_indices(self, index_hints: list[str]) -> list[str]:
        matched: list[str] = []
        for cached_index in self._cache:
            for hint in index_hints:
                if fnmatch.fnmatch(cached_index, hint):
                    matched.append(cached_index)
                    break
        return matched


    def cache_status(self) -> dict[str, object]:
        is_stale = True
        if self._last_refreshed is not None:
            age = (
                datetime.now(timezone.utc) - self._last_refreshed
            ).total_seconds()
            is_stale = (
                age > self._settings.schema_cache_refresh_interval_seconds
            )

        total_fields = sum(len(fields) for fields in self._cache.values())

        return {
            "last_refreshed": (
                self._last_refreshed.isoformat()
                if self._last_refreshed is not None
                else None
            ),
            "index_count": len(self._cache),
            "field_count": total_fields,
            "is_stale": is_stale,
        }
