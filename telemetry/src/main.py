from __future__ import annotations

import asyncio
import logging
import os
from contextlib import asynccontextmanager
from datetime import datetime
from pathlib import Path
from typing import Any

from fastapi import FastAPI, File, Form, HTTPException, Request, UploadFile
from pydantic import BaseModel, Field
from pydantic_settings import BaseSettings, SettingsConfigDict

from nexgen_shared.logging import configure_structlog, get_logger
from nexgen_shared.schemas import Alert, AnomalyReport, AnomalyRequest

from .anomaly import LINE_THRESHOLD, WARM_STORE, LiveDetector, line_score, severity
from .drain import Drain
from .es import LogStore
from .forecast import evaluate, novel_alert
from .parsers import parse_lines
from .watcher import AlertBook, Watcher, field

HERE = Path(__file__).resolve().parent.parent


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=HERE / ".env", extra="ignore")

    elasticsearch_url: str = "http://localhost:9200"
    elasticsearch_username: str = ""
    elasticsearch_password: str = ""
    template_store_path: Path = HERE / "data" / "templates.json"
    watch_enabled: bool = True
    watch_interval_seconds: float = 60.0
    watch_window_minutes: int = 60
    alert_webhook_url: str = ""
    log_level: str = "INFO"


class IngestLines(BaseModel):
    lines: list[str] = Field(min_length=1)
    service: str | None = None
    format: str = "auto"


class IngestSummary(BaseModel):
    format: str
    records: int
    indices: dict[str, int]
    new_templates: int
    anomalous_records: int
    alerts: list[Alert] = []


class ForecastRequest(BaseModel):
    service: str
    counts: list[float]
    bucket_minutes: float = 1.0


@asynccontextmanager
async def lifespan(app: FastAPI):
    settings = Settings()
    configure_structlog(log_level=settings.log_level)
    logging.getLogger("elastic_transport").setLevel(logging.ERROR)
    app.state.settings = settings
    app.state.log = get_logger(service="telemetry")
    app.state.drain = Drain.load(settings.template_store_path)
    app.state.detector = LiveDetector(app.state.drain)
    app.state.store = LogStore(settings.elasticsearch_url, settings.elasticsearch_username, settings.elasticsearch_password)
    app.state.alerts = AlertBook(webhook=settings.alert_webhook_url)
    app.state.watcher = Watcher(app.state.store, app.state.drain, app.state.alerts,
                                settings.watch_interval_seconds, settings.watch_window_minutes)
    task = asyncio.create_task(app.state.watcher.run()) if settings.watch_enabled else None
    app.state.log.info("startup", templates=len(app.state.drain.clusters), watch=settings.watch_enabled)
    try:
        yield
    finally:
        if task:
            task.cancel()
        app.state.drain.save(settings.template_store_path)
        await app.state.store.close()


app = FastAPI(title="nexgen-telemetry", lifespan=lifespan)


@app.get("/health")
async def health(request: Request) -> dict[str, Any]:
    state = request.app.state
    return {
        "status": "ok", "service": "telemetry", "elasticsearch": await state.store.ping(),
        "templates": len(state.drain.clusters), "lines_seen": state.drain.total,
        "watcher_last_run": state.watcher.last_run,
    }


async def _ingest(request: Request, records: list[dict], fmt: str) -> IngestSummary:
    state = request.app.state
    drain: Drain = state.drain
    warm = drain.total >= WARM_STORE
    new_templates = anomalous = 0
    fresh: list[Alert] = []
    for record in records:
        level = severity(record.get("log.level"))
        cluster, created = drain.add(record.get("message", ""), level)
        score = line_score(drain.rarity(cluster), level)
        record["log.template"] = cluster.template
        record["log.template_id"] = cluster.cluster_id
        record["log.anomaly_score"] = score
        new_templates += created
        anomalous += score >= LINE_THRESHOLD
        if created and warm and level >= 3:
            alert = novel_alert(record["service.name"], cluster.template, record["log.level"],
                                datetime.fromisoformat(record["@timestamp"]))
            if state.alerts.add(alert):
                fresh.append(alert)
    try:
        indices = await state.store.bulk(records)
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"E003: Elasticsearch bulk ingest failed: {exc}") from exc
    await asyncio.to_thread(drain.save, state.settings.template_store_path)
    return IngestSummary(format=fmt, records=len(records), indices=indices, new_templates=new_templates,
                         anomalous_records=anomalous, alerts=fresh)


@app.post("/ingest", response_model=IngestSummary)
async def ingest(body: IngestLines, request: Request) -> IngestSummary:
    fmt, records = parse_lines(body.lines, body.service, body.format)
    if not records:
        raise HTTPException(status_code=400, detail="no log lines")
    return await _ingest(request, records, fmt)


@app.post("/ingest/file", response_model=IngestSummary)
async def ingest_file(request: Request, file: UploadFile = File(...), service: str | None = Form(None),
                      format: str = Form("auto")) -> IngestSummary:
    text = (await file.read()).decode("utf-8", errors="replace")
    name = os.path.splitext(os.path.basename(file.filename or ""))[0]
    fmt, records = parse_lines(text.splitlines(), service or None, format)
    if not records:
        raise HTTPException(status_code=400, detail="file contains no log lines")
    if not service and name and fmt in ("generic", "syslog", "access"):
        for record in records:
            if record["service.name"] in ("unknown", "web"):
                record["service.name"] = name.lower()
    return await _ingest(request, records, fmt)


@app.post("/ingest/events", response_model=IngestSummary)
async def ingest_events(events: list[dict[str, Any]], request: Request) -> IngestSummary:
    records = []
    for event in events:
        path = field(event, "log.file.path") or event.get("path") or ""
        service = field(event, "service.name") or event.get("service") or (Path(path).stem if path else None)
        _, parsed = parse_lines([str(event.get("message", ""))], service)
        records.extend(parsed)
    if not records:
        raise HTTPException(status_code=400, detail="no events")
    return await _ingest(request, records, "logstash")


@app.post("/detect", response_model=AnomalyReport)
async def detect(body: AnomalyRequest, request: Request) -> AnomalyReport:
    return await asyncio.to_thread(request.app.state.detector.report, body.query_id, body.hits)


@app.get("/alerts", response_model=list[Alert])
async def alerts(request: Request, limit: int = 50) -> list[Alert]:
    return request.app.state.alerts.latest(limit)


@app.post("/alerts/scan", response_model=list[Alert])
async def scan(request: Request) -> list[Alert]:
    try:
        return await request.app.state.watcher.tick()
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"E003: {exc}") from exc


@app.post("/forecast", response_model=list[Alert])
async def forecast(body: ForecastRequest) -> list[Alert]:
    return evaluate(body.service, body.counts, bucket_minutes=body.bucket_minutes)


@app.get("/stats/timeline")
async def timeline(request: Request, minutes: int = 60, bucket: str = "1m") -> dict[str, Any]:
    try:
        return await request.app.state.store.timeline(minutes, bucket)
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"E003: {exc}") from exc


@app.get("/templates")
async def templates(request: Request, limit: int = 50) -> list[dict[str, Any]]:
    drain: Drain = request.app.state.drain
    ranked = sorted(drain.clusters.values(), key=lambda c: (-c.max_level, -c.size))[:limit]
    return [{"id": c.cluster_id, "template": c.template, "count": c.size,
             "max_level": ["DEBUG", "INFO", "WARN", "ERROR", "FATAL"][c.max_level],
             "rarity": round(drain.rarity(c), 3)} for c in ranked]
