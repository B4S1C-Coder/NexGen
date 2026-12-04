from __future__ import annotations

import asyncio
import json
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Any

import httpx
from fastapi import FastAPI, File, Form, HTTPException, Request, UploadFile
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

from nexgen_shared.logging import configure_structlog, get_logger
from nexgen_shared.schemas import RCAReport, UserQuery

from src.orchestrator import MasterOrchestrator
from src.settings import MASTER_DIR, Settings


class Ask(BaseModel):
    question: str
    session_id: str | None = None


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    settings = Settings()
    configure_structlog(log_level=settings.log_level)
    app.state.orchestrator = MasterOrchestrator(settings)
    get_logger(service="master").info(
        "startup", mock_services=settings.mock_services, llm_enabled=app.state.orchestrator.llm_enabled
    )
    yield
    await app.state.orchestrator.executor.aclose()


app = FastAPI(title="nexgen-master", lifespan=lifespan)
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])


def orchestrator_of(request: Request) -> MasterOrchestrator:
    return request.app.state.orchestrator


@app.get("/health")
async def health() -> dict[str, Any]:
    return {"status": "ok", "service": "master"}


@app.post("/query", response_model=RCAReport)
async def query(user_query: UserQuery, request: Request) -> RCAReport:
    return await orchestrator_of(request).execute_query(user_query)


@app.post("/query/stream")
async def query_stream(body: Ask, request: Request) -> StreamingResponse:
    orchestrator = orchestrator_of(request)
    user_query = UserQuery(
        query_id=str(uuid.uuid4()), raw_text=body.question, session_id=body.session_id or str(uuid.uuid4()),
        timestamp_utc=datetime.now(timezone.utc),
    )
    queue: asyncio.Queue[dict[str, Any] | None] = asyncio.Queue()

    async def progress(event: dict[str, Any]) -> None:
        await queue.put(event)

    async def run() -> None:
        try:
            await orchestrator.execute_query(user_query, progress)
        finally:
            await queue.put(None)

    async def events() -> AsyncIterator[str]:
        task = asyncio.create_task(run())
        yield f"event: start\ndata: {json.dumps({'query_id': user_query.query_id, 'session_id': user_query.session_id})}\n\n"
        while (event := await queue.get()) is not None:
            yield f"event: {event['stage']}\ndata: {json.dumps(event, default=str)}\n\n"
        await task

    return StreamingResponse(events(), media_type="text/event-stream", headers={"Cache-Control": "no-cache"})


@app.get("/session/{session_id}")
async def get_session(session_id: str, request: Request) -> dict[str, Any]:
    state = await orchestrator_of(request).sessions.get(session_id)
    if state is None:
        raise HTTPException(status_code=404, detail=f"session {session_id} not found")
    return state.model_dump(mode="json")


@app.get("/incidents")
async def incidents(request: Request) -> list[dict[str, Any]]:
    return list(orchestrator_of(request).incidents)


@app.get("/topology")
async def topology(request: Request) -> dict[str, Any]:
    return orchestrator_of(request).topology.graph


@app.get("/dashboard/status")
async def status(request: Request) -> dict[str, Any]:
    o = orchestrator_of(request)
    s = o.settings
    targets = {"query": s.query_service_url, "rag": s.rag_service_url, "telemetry": s.telemetry_service_url}

    async def probe(url: str) -> dict[str, Any]:
        try:
            return {"up": True, **await o.executor.get_json(f"{url}/health", timeout=2)}
        except (httpx.HTTPError, ValueError):
            return {"up": False}

    results = await asyncio.gather(*(probe(u) for u in targets.values()))
    return {
        "mock_services": s.mock_services, "llm": o.llm_enabled, "model": s.openai_model_name.split(",")[0].strip() if o.llm_enabled else None,
        "services": {"master": {"up": True}, **dict(zip(targets, results))},
    }


@app.get("/dashboard/timeline")
async def timeline(request: Request, minutes: int = 60, bucket: str = "1m") -> dict[str, Any]:
    o = orchestrator_of(request)
    try:
        return await o.executor.get_json(
            f"{o.settings.telemetry_service_url}/stats/timeline?minutes={minutes}&bucket={bucket}", timeout=10)
    except (httpx.HTTPError, ValueError):
        if o.fixtures is not None:
            return o.fixtures.timeline()
        return {"times": [], "series": {}, "unavailable": True}


@app.get("/dashboard/alerts")
async def alerts(request: Request, limit: int = 30) -> list[dict[str, Any]]:
    o = orchestrator_of(request)
    try:
        return await o.executor.get_json(f"{o.settings.telemetry_service_url}/alerts?limit={limit}")
    except (httpx.HTTPError, ValueError):
        return []


@app.post("/dashboard/ingest")
async def ingest(request: Request, file: UploadFile = File(...), service: str = Form(""),
                 format: str = Form("auto")) -> dict[str, Any]:
    o = orchestrator_of(request)
    content = await file.read()
    try:
        async with httpx.AsyncClient(timeout=120) as client:
            response = await client.post(
                f"{o.settings.telemetry_service_url}/ingest/file",
                files={"file": (file.filename or "upload.log", content)},
                data={"service": service, "format": format},
            )
    except httpx.HTTPError as exc:
        raise HTTPException(status_code=503, detail=f"telemetry service unreachable: {exc!r}") from exc
    if response.status_code >= 400:
        raise HTTPException(status_code=response.status_code, detail=response.text)
    return response.json()


UI_DIR = MASTER_DIR / "ui"
if UI_DIR.exists():
    app.mount("/", StaticFiles(directory=UI_DIR, html=True), name="ui")
