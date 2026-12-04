from __future__ import annotations

from datetime import datetime
from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field


class UserQuery(BaseModel):

    model_config = ConfigDict(extra="forbid")

    query_id: str
    raw_text: str
    session_id: str
    timestamp_utc: datetime


class TimeRange(BaseModel):

    model_config = ConfigDict(extra="forbid")

    from_: str = Field(validation_alias="from", serialization_alias="from")
    to: str


class SchemaContextPayload(BaseModel):

    model_config = ConfigDict(extra="forbid")

    known_fields: list[str]
    value_samples: dict[str, list[str]] = Field(default_factory=dict)


class LogRetrievalRequest(BaseModel):

    model_config = ConfigDict(extra="forbid")

    query_id: str
    natural_language: str
    index_hints: list[str]
    time_range: TimeRange
    max_results: int
    schema_context: SchemaContextPayload


class LogHit(BaseModel):

    model_config = ConfigDict(extra="allow")

    timestamp: datetime | None = None
    service: str | None = None
    level: str | None = None
    message: str | None = None
    trace_id: str | None = None


LogRetrievalStatus = Literal["success", "partial", "failure"]


class LogRetrievalResult(BaseModel):

    model_config = ConfigDict(extra="forbid")

    query_id: str
    status: LogRetrievalStatus
    kql_generated: str
    syntax_valid: bool
    refinement_attempts: int
    hits: list[LogHit]
    hit_count: int
    error: str | None


class KnowledgeTimeWindow(BaseModel):

    model_config = ConfigDict(extra="forbid")

    not_after: datetime


class KnowledgeRequest(BaseModel):

    model_config = ConfigDict(extra="forbid")

    query_id: str
    semantic_query: str
    source_filters: list[str]
    time_window: KnowledgeTimeWindow
    max_chunks: int
    compression_budget_tokens: int


AuthorityTier = Literal["A", "B"]
KnowledgeResultStatus = Literal["success", "partial", "failure"]


class KnowledgeChunk(BaseModel):

    model_config = ConfigDict(extra="forbid")

    chunk_id: str
    source_type: str
    source_uri: str
    authority_tier: AuthorityTier
    recency_score: Annotated[float, Field(ge=0.0, le=1.0)]
    content: str
    retrieved_at: datetime


class KnowledgeResult(BaseModel):

    model_config = ConfigDict(extra="forbid")

    query_id: str
    status: KnowledgeResultStatus
    chunks: list[KnowledgeChunk]
    total_tokens_after_compression: int
    conflict_detected: bool
    error: str | None


class RCASynthesisInput(BaseModel):

    model_config = ConfigDict(extra="forbid")

    query_id: str
    original_query: str
    log_evidence: list[LogHit]
    knowledge_context: list[KnowledgeChunk]
    reasoning_trace: list[str]


class RCAEvidenceItem(BaseModel):

    model_config = ConfigDict(extra="allow")

    type: str
    ref: str
    snippet: str | None = None


class RCAReport(BaseModel):

    model_config = ConfigDict(extra="forbid")

    query_id: str
    root_cause_summary: str
    confidence: Annotated[float, Field(ge=0.0, le=1.0)]
    evidence: list[RCAEvidenceItem]
    recommended_actions: list[str]
    reasoning_trace_summary: str
    mttr_estimate_minutes: int
    generated_at: datetime
    root_cause_service: str | None = None
    kql_generated: str | None = None
    anomalies: list["ServiceAnomaly"] = Field(default_factory=list)
    timings_ms: dict[str, float] = Field(default_factory=dict)


class AnomalyRequest(BaseModel):

    model_config = ConfigDict(extra="forbid")

    query_id: str
    hits: list[LogHit]


class ServiceAnomaly(BaseModel):

    model_config = ConfigDict(extra="forbid")

    service: str
    score: Annotated[float, Field(ge=0.0, le=1.0)]
    anomalous_lines: int
    total_lines: int
    onset: datetime | None = None
    top_templates: list[str] = Field(default_factory=list)


class AnomalyReport(BaseModel):

    model_config = ConfigDict(extra="forbid")

    query_id: str
    status: LogRetrievalStatus
    services: list[ServiceAnomaly]
    novel_templates: int = 0
    error: str | None = None


AlertKind = Literal["spike", "trend", "novel"]


class Alert(BaseModel):

    model_config = ConfigDict(extra="forbid")

    alert_id: str
    service: str
    kind: AlertKind
    severity: Literal["warning", "critical"]
    message: str
    value: float
    threshold: float
    detected_at: datetime
    eta_minutes: int | None = None


RCAReport.model_rebuild()


def _dump_load_roundtrip(model: type[BaseModel], data: dict[str, Any]) -> dict[str, Any]:
    inst = model.model_validate(data)
    dumped = inst.model_dump(mode="json")
    return dumped
