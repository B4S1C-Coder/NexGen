from __future__ import annotations

import socket
import uuid

import pytest
from elasticsearch import AsyncElasticsearch

from src.executor import ElasticsearchExecutor
from src.schema_linker import FieldMeta, SchemaContext


ES_URL = "http://localhost:9200"


def _es_running() -> bool:
    with socket.socket() as sock:
        sock.settimeout(0.5)
        return sock.connect_ex(("localhost", 9200)) == 0


requires_es = pytest.mark.skipif(not _es_running(), reason="needs Elasticsearch on localhost:9200")

TEST_INDEX = f"nexgen-test-{uuid.uuid4().hex[:8]}"


def make_schema_ctx() -> SchemaContext:
    return SchemaContext(
        selected_indices=[TEST_INDEX],
        relevant_fields=[
            FieldMeta("service.name", "keyword"),
            FieldMeta("log.level", "keyword"),
            FieldMeta("message", "text"),
            FieldMeta("trace.id", "keyword"),
        ],
        time_field="@timestamp",
        max_result_size=10,
    )


async def create_and_seed_index(client: AsyncElasticsearch) -> None:
    try:
        await client.indices.delete(index=TEST_INDEX)
    except Exception:
        pass

    await client.indices.create(
        index=TEST_INDEX,
        body={
            "mappings": {
                "properties": {
                    "service.name": {"type": "keyword"},
                    "log.level":    {"type": "keyword"},
                    "message":      {"type": "text"},
                    "trace.id":     {"type": "keyword"},
                }
            }
        },
    )

    await client.index(
        index=TEST_INDEX,
        id="test-doc-1",
        body={
            "service.name": "payments",
            "log.level":    "ERROR",
            "message":      "Connection refused to db-primary",
            "trace.id":     "abc-123-xyz",
        },
        refresh="wait_for",
    )


async def delete_index(client: AsyncElasticsearch) -> None:
    try:
        await client.indices.delete(index=TEST_INDEX)
    except Exception:
        pass


@requires_es
class TestExecutorWithRealElasticsearch:

    @pytest.mark.asyncio
    async def test_term_query_returns_seeded_document(self) -> None:
        client = AsyncElasticsearch(ES_URL)
        try:
            await create_and_seed_index(client)

            executor = ElasticsearchExecutor()
            await executor.startup()
            try:
                result = await executor.execute(
                    kql='service.name: "payments"',
                    schema_ctx=make_schema_ctx(),
                    max_results=10,
                )
            finally:
                await executor.shutdown()

            assert result.total >= 1, (
                f"Expected at least 1 hit, got {result.total}"
            )
            assert len(result.hits) >= 1
            assert result.timed_out is False

        finally:
            await delete_index(client)
            await client.close()

    @pytest.mark.asyncio
    async def test_and_query_returns_correct_document(self) -> None:
        client = AsyncElasticsearch(ES_URL)
        try:
            await create_and_seed_index(client)

            executor = ElasticsearchExecutor()
            await executor.startup()
            try:
                result = await executor.execute(
                    kql='service.name: "payments" AND log.level: "ERROR"',
                    schema_ctx=make_schema_ctx(),
                    max_results=10,
                )
            finally:
                await executor.shutdown()

            assert result.total >= 1
            assert len(result.hits) >= 1

        finally:
            await delete_index(client)
            await client.close()

    @pytest.mark.asyncio
    async def test_non_matching_query_returns_zero_hits(self) -> None:
        client = AsyncElasticsearch(ES_URL)
        try:
            await create_and_seed_index(client)

            executor = ElasticsearchExecutor()
            await executor.startup()
            try:
                result = await executor.execute(
                    kql='service.name: "nonexistent-service-xyz"',
                    schema_ctx=make_schema_ctx(),
                    max_results=10,
                )
            finally:
                await executor.shutdown()

            assert result.total == 0
            assert result.hits == []
            assert result.timed_out is False

        finally:
            await delete_index(client)
            await client.close()

    @pytest.mark.asyncio
    async def test_executor_result_has_correct_structure(self) -> None:
        client = AsyncElasticsearch(ES_URL)
        try:
            await create_and_seed_index(client)

            executor = ElasticsearchExecutor()
            await executor.startup()
            try:
                result = await executor.execute(
                    kql='service.name: "payments"',
                    schema_ctx=make_schema_ctx(),
                    max_results=10,
                )
            finally:
                await executor.shutdown()

            assert isinstance(result.hits, list)
            assert isinstance(result.total, int)
            assert isinstance(result.timed_out, bool)
            assert isinstance(result.shards_failed, int)
            assert result.shards_failed == 0

        finally:
            await delete_index(client)
            await client.close()