from __future__ import annotations

import json
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from nexgen_shared.schemas import (
    KnowledgeChunk,
    KnowledgeRequest,
    KnowledgeResult,
    LogHit,
    LogRetrievalRequest,
    LogRetrievalResult,
)

from src.settings import MASTER_DIR

SCENARIOS_PATH = MASTER_DIR / "data" / "scenarios.json"


def _words(text: str) -> set[str]:
    return set(re.findall(r"[a-z0-9-]+", text.lower()))


class FixtureBackend:

    def __init__(self, path: Path = SCENARIOS_PATH) -> None:
        data = json.loads(path.read_text())
        self.date: str = data["date"]
        self.docs: dict[str, dict[str, str]] = data["docs"]
        self.scenarios: list[dict[str, Any]] = data["scenarios"]
        self.last: dict[str, Any] | None = None

    def find(self, question: str) -> dict[str, Any]:
        for scenario in self.scenarios:
            if scenario["question"] == question:
                return scenario
        words = _words(question)
        return max(self.scenarios, key=lambda s: len(words & _words(s["question"])))

    def logs(self, request: LogRetrievalRequest, question: str) -> LogRetrievalResult:
        scenario = self.find(question)
        self.last = scenario
        hits = [
            LogHit(
                timestamp=datetime.fromisoformat(f"{self.date}T{time}+00:00"),
                service=service,
                level=level,
                message=message,
                trace_id=f"{scenario['id']}-{i}",
            )
            for i, (time, service, level, message) in enumerate(scenario["logs"])
        ][: request.max_results]
        return LogRetrievalResult(
            query_id=request.query_id, status="success", kql_generated="(fixture)",
            syntax_valid=True, refinement_attempts=0, hits=hits, hit_count=len(hits), error=None,
        )

    def knowledge(self, request: KnowledgeRequest) -> KnowledgeResult:
        question = request.semantic_query
        exact = [s for s in self.scenarios if s["question"] == question]
        if exact:
            doc_ids = exact[0]["docs"]
        else:
            words = _words(question)
            doc_ids = sorted(self.docs, key=lambda d: -len(words & _words(self.docs[d]["content"])))[:2]
        now = datetime.now(timezone.utc)
        chunks = [
            KnowledgeChunk(
                chunk_id=doc_id, source_type=self.docs[doc_id]["type"],
                source_uri=self.docs[doc_id]["uri"], authority_tier=self.docs[doc_id]["tier"],  # type: ignore[arg-type]
                recency_score=0.9, content=self.docs[doc_id]["content"], retrieved_at=now,
            )
            for doc_id in doc_ids
        ][: request.max_chunks]
        return KnowledgeResult(
            query_id=request.query_id, status="success", chunks=chunks,
            total_tokens_after_compression=sum(len(c.content) // 4 for c in chunks),
            conflict_detected=False, error=None,
        )

    def timeline(self) -> dict[str, Any]:
        if self.last is None:
            return {"times": [], "series": {}, "demo": True}
        stamps = [datetime.fromisoformat(f"{self.date}T{row[0]}+00:00").replace(second=0) for row in self.last["logs"]]
        start, end = min(stamps), max(stamps)
        minutes = int((end - start).total_seconds() // 60) + 1
        times = [(start + timedelta(minutes=i)).isoformat() for i in range(minutes)]
        series: dict[str, dict[str, list[int]]] = {}
        for (_, service, level, _), at in zip(self.last["logs"], stamps):
            i = int((at - start).total_seconds() // 60)
            entry = series.setdefault(service, {"total": [0] * minutes})
            entry["total"][i] += 1
            entry.setdefault(level, [0] * minutes)[i] += 1
        return {"times": times, "series": series, "demo": True}
