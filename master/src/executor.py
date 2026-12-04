from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from typing import Any, NamedTuple

import httpx

from nexgen_shared.schemas import (
    AnomalyReport,
    AnomalyRequest,
    KnowledgeRequest,
    KnowledgeResult,
    KnowledgeTimeWindow,
    LogRetrievalRequest,
    LogRetrievalResult,
    SchemaContextPayload,
    TimeRange,
)

from src.fixtures import FixtureBackend
from src.planner import ExecutionGraph, ExecutionNode


class Fetched(NamedTuple):
    logs: LogRetrievalResult | None
    docs: KnowledgeResult | None
    anomalies: AnomalyReport | None


def failed_logs(query_id: str, error: str) -> LogRetrievalResult:
    return LogRetrievalResult(
        query_id=query_id, status="failure", kql_generated="", syntax_valid=False,
        refinement_attempts=0, hits=[], hit_count=0, error=f"E003: {error}",
    )


def failed_knowledge(query_id: str, error: str) -> KnowledgeResult:
    return KnowledgeResult(
        query_id=query_id, status="failure", chunks=[], total_tokens_after_compression=0,
        conflict_detected=False, error=f"E004: {error}",
    )


class DAGExecutor:

    def __init__(
        self,
        query_url: str = "http://localhost:8001",
        rag_url: str = "http://localhost:8002",
        fixtures: FixtureBackend | None = None,
        timeout: float = 30.0,
        telemetry_url: str = "http://localhost:8003",
    ) -> None:
        self.query_url = query_url
        self.rag_url = rag_url
        self.telemetry_url = telemetry_url
        self.fixtures = fixtures
        self.timeout = timeout
        self._client: httpx.AsyncClient | None = None

    async def aclose(self) -> None:
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    async def execute(self, graph: ExecutionGraph, question: str) -> Fetched:
        tasks: dict[str, asyncio.Task] = {}

        async def run(node: ExecutionNode) -> Any:
            if node.dependencies:
                await asyncio.gather(*(tasks[d] for d in node.dependencies if d in tasks))
            return await self._run(node, graph.query_id, question, tasks)

        for node in graph.nodes:
            if node.action_type != "SYNTHESIZE":
                tasks[node.step_id] = asyncio.create_task(run(node))
        await asyncio.gather(*tasks.values())
        results = [t.result() for t in tasks.values()]
        return Fetched(
            next((r for r in results if isinstance(r, LogRetrievalResult)), None),
            next((r for r in results if isinstance(r, KnowledgeResult)), None),
            next((r for r in results if isinstance(r, AnomalyReport)), None),
        )

    async def _run(self, node: ExecutionNode, query_id: str, question: str, tasks: dict[str, asyncio.Task]) -> Any:
        if node.action_type == "FETCH_LOGS":
            return await self._fetch_logs(node, query_id, question)
        if node.action_type == "FETCH_DOCS":
            return await self._fetch_docs(query_id, question)
        if node.action_type == "DETECT_ANOMALIES":
            logs = tasks["fetch_logs"].result() if "fetch_logs" in tasks else None
            return await self._detect(query_id, logs)
        return None

    async def _fetch_logs(self, node: ExecutionNode, query_id: str, question: str) -> LogRetrievalResult:
        request = LogRetrievalRequest(
            query_id=query_id,
            natural_language=node.payload.get("natural_language", question),
            index_hints=node.payload.get("index_hints", []),
            time_range=TimeRange.model_validate({"from": node.payload.get("time_from", "now-1h"), "to": "now"}),
            max_results=200,
            schema_context=SchemaContextPayload(known_fields=["service.name", "log.level", "message"]),
        )
        if self.fixtures:
            return self.fixtures.logs(request, question)
        try:
            return LogRetrievalResult.model_validate(await self._post(f"{self.query_url}/retrieve", request))
        except httpx.HTTPError as exc:
            return failed_logs(query_id, f"query service call failed: {exc!r}")

    async def _fetch_docs(self, query_id: str, question: str) -> KnowledgeResult:
        request = KnowledgeRequest(
            query_id=query_id,
            semantic_query=question,
            source_filters=["runbooks", "jira", "slack", "github"],
            time_window=KnowledgeTimeWindow(not_after=datetime.now(timezone.utc)),
            max_chunks=5,
            compression_budget_tokens=2000,
        )
        if self.fixtures:
            return self.fixtures.knowledge(request)
        try:
            return KnowledgeResult.model_validate(await self._post(f"{self.rag_url}/knowledge", request))
        except httpx.HTTPError as exc:
            return failed_knowledge(query_id, f"rag service call failed: {exc!r}")

    async def _detect(self, query_id: str, logs: LogRetrievalResult | None) -> AnomalyReport | None:
        if logs is None or not logs.hits:
            return None
        request = AnomalyRequest(query_id=query_id, hits=logs.hits)
        try:
            return AnomalyReport.model_validate(await self._post(f"{self.telemetry_url}/detect", request, timeout=10))
        except (httpx.HTTPError, ValueError) as exc:
            return AnomalyReport(query_id=query_id, status="failure", services=[], error=f"anomaly service: {exc!r}")

    async def _post(self, url: str, request: Any, timeout: float | None = None) -> object:
        if self._client is None:
            self._client = httpx.AsyncClient(timeout=self.timeout)
        response = await self._client.post(url, json=request.model_dump(mode="json", by_alias=True),
                                           timeout=timeout or self.timeout)
        response.raise_for_status()
        return response.json()

    async def get_json(self, url: str, timeout: float = 5.0) -> Any:
        if self._client is None:
            self._client = httpx.AsyncClient(timeout=self.timeout)
        response = await self._client.get(url, timeout=timeout)
        response.raise_for_status()
        return response.json()
