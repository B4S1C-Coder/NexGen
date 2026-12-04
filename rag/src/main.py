from __future__ import annotations

from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, HTTPException
import asyncio
from datetime import datetime, timezone
import httpx

from qdrant_client import AsyncQdrantClient, QdrantClient

from nexgen_shared.logging import configure_structlog, get_logger
from nexgen_shared.schemas import KnowledgeChunk, KnowledgeRequest, KnowledgeResult

from .authority import AuthorityScorer
from .compactor import LLMLingua2Compactor
from .conflict import ConflictDetector
from .connectors.jira import JiraConnector
from .connectors.local_file import LocalFileConnector
from .connectors.slack import SlackConnector
from .debate import MultiAgentDebate
from .dense import DenseRetriever
from .fusion import WRRFFusion
from .id_preservation import TechnicalIDPreservationLayer
from .ingest_service import (
    IngestRequest,
    IngestResponse,
    IngestService,
    OllamaEmbedder,
    UnsupportedSourceError,
)
from .preprocessor import Preprocessor, RankedChunk
from .reranker import CrossEncoderReranker
from .settings import Settings
from .sparse import SparseRetriever


@asynccontextmanager
async def lifespan(app: FastAPI):

    settings = Settings()
    app.state.settings = settings

    configure_structlog(log_level=settings.log_level, json_format=False)
    app.state.log = get_logger(service="rag", query_id=None)
    app.state.log.info("startup", rag_port=settings.rag_port)

    app.state.ingest_service = IngestService(
        qdrant_client=QdrantClient(url=settings.qdrant_url),
        connectors=_connectors(settings),
        preprocessor=Preprocessor(),
        embedder=OllamaEmbedder(
            base_url=settings.llamacpp_embed_server_url,
            model=settings.embedding_model,
        ),
        dense_collection=settings.dense_collection,
        sparse_collection=settings.sparse_collection,
    )

    async_qdrant_client = AsyncQdrantClient(url=settings.qdrant_url)
    httpx_client = httpx.AsyncClient()
    app.state.async_qdrant_client = async_qdrant_client
    app.state.httpx_client = httpx_client
    app.state.dense_retriever = DenseRetriever(async_qdrant_client, httpx_client, settings)
    app.state.sparse_retriever = SparseRetriever(async_qdrant_client, settings)
    app.state.fusion = WRRFFusion(settings)
    app.state.reranker = CrossEncoderReranker(settings)
    app.state.authority_scorer = AuthorityScorer()

    app.state.conflict_detector = ConflictDetector(settings)
    app.state.debate = MultiAgentDebate(settings)
    app.state.compactor = LLMLingua2Compactor(
        model_name=settings.llmlingua2_model,
    )
    app.state.id_preservation = TechnicalIDPreservationLayer()

    task = asyncio.create_task(_auto_ingest(app)) if settings.auto_ingest else None
    try:
        yield
    finally:
        if task:
            task.cancel()
        await httpx_client.aclose()
        await async_qdrant_client.close()
        app.state.log.info("shutdown")


async def _auto_ingest(app: FastAPI) -> None:
    for attempt in range(60):
        try:
            result = await app.state.ingest_service.ingest(IngestRequest(source_type="local_file", full_reindex=True))
            app.state.log.info("auto_ingest", documents=result.documents_indexed, chunks=result.chunks_indexed)
            return
        except Exception as exc:
            app.state.log.info("auto_ingest_waiting", attempt=attempt, error=str(exc)[:120])
            await asyncio.sleep(10)


app = FastAPI(title="nexgen-rag", lifespan=lifespan)


@app.get("/health")
async def health() -> dict[str, Any]:

    return {"status": "ok", "service": "rag"}


@app.post("/ingest", response_model=IngestResponse)
async def ingest(request: IngestRequest) -> IngestResponse:

    try:
        return await app.state.ingest_service.ingest(request)
    except UnsupportedSourceError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


@app.post("/knowledge", response_model=KnowledgeResult)
async def knowledge(request: KnowledgeRequest) -> KnowledgeResult:
    try:
        return await _knowledge(request)
    except Exception as exc:
        app.state.log.exception("knowledge_failed", query_id=request.query_id)
        return KnowledgeResult(
            query_id=request.query_id, status="failure", chunks=[],
            total_tokens_after_compression=0, conflict_detected=False, error=f"E004: {exc}",
        )


async def _knowledge(request: KnowledgeRequest) -> KnowledgeResult:
    state = app.state
    log = state.log

    dense_chunks, sparse_chunks = await asyncio.gather(
        state.dense_retriever.retrieve(request),
        state.sparse_retriever.retrieve(request),
        return_exceptions=True,
    )
    if isinstance(dense_chunks, Exception) and isinstance(sparse_chunks, Exception):
        raise dense_chunks
    degraded = []
    if isinstance(dense_chunks, Exception):
        log.warning("dense_failed", error=str(dense_chunks))
        degraded.append("dense retrieval unavailable")
        dense_chunks = []
    if isinstance(sparse_chunks, Exception):
        log.warning("sparse_failed", error=str(sparse_chunks))
        degraded.append("sparse retrieval unavailable")
        sparse_chunks = []

    w_dense, w_sparse = state.fusion.classify_query(request.semantic_query)
    fused = state.fusion.fuse(dense_chunks, sparse_chunks, w_dense, w_sparse)
    candidates = fused[: request.max_chunks * 2]
    reranked = await asyncio.to_thread(state.reranker.rerank, request.semantic_query, candidates)
    top_chunks = state.authority_scorer.score(reranked)[: request.max_chunks]

    conflict_pairs = await asyncio.to_thread(state.conflict_detector.detect_conflicts, top_chunks)
    unresolved = []
    for pair in conflict_pairs:
        try:
            winner = await state.debate.resolve(pair)
            top_chunks = _replace_conflict_loser(top_chunks, pair, winner)
        except Exception as exc:
            log.warning("debate_failed", error=str(exc), chunk_i=pair.chunk_i.chunk_id, chunk_j=pair.chunk_j.chunk_id)
            unresolved.append(f"{pair.chunk_i.chunk_id} vs {pair.chunk_j.chunk_id}")
            loser = pair.chunk_j if pair.chunk_i.score >= pair.chunk_j.score else pair.chunk_i
            top_chunks = [c for c in top_chunks if c.chunk_id != loser.chunk_id]

    retrieved_at = datetime.now(timezone.utc)
    per_chunk_budget = max(1, request.compression_budget_tokens // max(1, len(top_chunks)))

    def compress_all() -> list[KnowledgeChunk]:
        out = []
        for chunk in top_chunks:
            compressed = state.compactor.compress([chunk.content], budget_tokens=per_chunk_budget)
            kept = state.id_preservation.verify_and_reinject([chunk.content], compressed)
            if kept.text.strip():
                out.append(_to_knowledge_chunk(chunk, kept.text, retrieved_at))
        return out

    knowledge_chunks = await asyncio.to_thread(compress_all)
    error = None
    if unresolved:
        error = f"E007: conflict unresolved ({'; '.join(unresolved)}), kept the higher-ranked chunk"
    elif degraded:
        error = "; ".join(degraded)

    return KnowledgeResult(
        query_id=request.query_id,
        status="partial" if error else "success",
        chunks=knowledge_chunks,
        total_tokens_after_compression=sum(len(c.content.split()) for c in knowledge_chunks),
        conflict_detected=bool(conflict_pairs),
        error=error,
    )


def _connectors(settings: Settings) -> dict:
    def configured(value: str | None) -> bool:
        return bool(value) and "changeme" not in value

    connectors = {"local_file": LocalFileConnector(settings.docs_path)}
    if configured(settings.jira_base_url) and configured(settings.jira_api_token):
        connectors["jira"] = JiraConnector(settings.jira_base_url, settings.jira_api_token)
    if configured(settings.slack_bot_token):
        connectors["slack"] = SlackConnector(settings.slack_bot_token)
    return connectors


def _to_knowledge_chunk(chunk: RankedChunk, text: str, retrieved_at: datetime) -> KnowledgeChunk:
    return KnowledgeChunk(
        chunk_id=chunk.chunk_id,
        source_type=chunk.metadata.source_type,
        source_uri=chunk.metadata.source_uri,
        authority_tier=chunk.metadata.authority_tier,
        recency_score=chunk.metadata.recency_score,
        content=text,
        retrieved_at=retrieved_at,
    )


def _replace_conflict_loser(
    chunks: list[RankedChunk],
    pair: "ConflictPair",  # noqa: F821 — forward ref to avoid circular import
    winner: RankedChunk,
) -> list[RankedChunk]:
    loser_ids = {pair.chunk_i.chunk_id, pair.chunk_j.chunk_id}

    if winner.chunk_id.endswith("-merged"):
        result = [c for c in chunks if c.chunk_id not in loser_ids]
        result.append(winner)
    elif winner.chunk_id == pair.chunk_i.chunk_id:
        result = [c for c in chunks if c.chunk_id != pair.chunk_j.chunk_id]
    else:
        result = [c for c in chunks if c.chunk_id != pair.chunk_i.chunk_id]

    return result
