from __future__ import annotations

import json
import logging
from collections import Counter
from datetime import datetime

from openai import AsyncOpenAI
from pydantic import BaseModel

from nexgen_shared.schemas import AnomalyReport, LogHit, RCASynthesisInput

from src.context import log_line
from src.llm import ask_json, load_prompt

logger = logging.getLogger(__name__)

PROBLEM_LEVELS = {"WARN", "WARNING", "ERROR", "FATAL", "CRITICAL"}


class Hypothesis(BaseModel):

    culprit_service: str
    symptom_service: str
    first_seen: datetime | None
    example_error: str
    supporting_logs: int


def is_problem(hit: LogHit) -> bool:
    return (hit.level or "").upper() in PROBLEM_LEVELS


class ReasonerAgent:

    def __init__(
        self, services: list[str], llm: AsyncOpenAI | None = None, model: str = "", max_candidates: int = 5,
        callers: dict[str, int] | None = None,
    ) -> None:
        self.services = services
        self.callers = callers or {}
        self.llm = llm
        self.model = model
        self.max_candidates = max_candidates

    def pick_symptom(self, context: RCASynthesisInput, named_services: list[str]) -> str:
        if named_services:
            return named_services[0]
        counts = Counter(h.service for h in context.log_evidence if is_problem(h) and h.service)
        return counts.most_common(1)[0][0] if counts else "unknown"

    def candidates(self, context: RCASynthesisInput, symptom: str, anomalies: AnomalyReport | None = None) -> list[Hypothesis]:
        score = {a.service: a.score for a in anomalies.services} if anomalies else {}
        first_seen: dict[str, datetime | None] = {}
        first_error: dict[str, datetime | None] = {}
        example: dict[str, str] = {}
        support: Counter[str] = Counter()

        for hit in context.log_evidence:
            if not is_problem(hit):
                continue
            message = (hit.message or "").lower()
            involved = {hit.service} if hit.service else set()
            involved |= {s for s in self.services if s in message}
            for service in involved:
                support[service] += 1
                first_seen.setdefault(service, hit.timestamp)
                example.setdefault(service, hit.message or "")
                if (hit.level or "").upper() in ("ERROR", "FATAL", "CRITICAL"):
                    first_error.setdefault(service, hit.timestamp)

        def rank(service: str) -> tuple[float, float, bool, int, float, int]:
            seen, err = first_seen[service], first_error.get(service)
            return (err.timestamp() if err else float("inf"), seen.timestamp() if seen else float("inf"),
                    service == symptom, -self.callers.get(service, 0), -score.get(service, 0.0), -support[service])

        return [
            Hypothesis(
                culprit_service=s, symptom_service=symptom, first_seen=first_seen[s],
                example_error=example[s], supporting_logs=support[s],
            )
            for s in sorted(first_seen, key=rank)[: self.max_candidates]
        ]

    async def reason(
        self, context: RCASynthesisInput, named_services: list[str], anomalies: AnomalyReport | None = None
    ) -> list[Hypothesis]:
        symptom = self.pick_symptom(context, named_services)
        ranked = self.candidates(context, symptom, anomalies)
        if self.llm is None or len(ranked) < 2:
            return ranked
        try:
            return await self._llm_rerank(context, ranked, anomalies)
        except Exception as exc:
            logger.warning("LLM re-rank failed, using rule order: %s", exc)
            return ranked

    async def _llm_rerank(
        self, context: RCASynthesisInput, ranked: list[Hypothesis], anomalies: AnomalyReport | None = None
    ) -> list[Hypothesis]:
        payload = {
            "question": context.original_query,
            "symptom_service": ranked[0].symptom_service,
            "candidates": [h.culprit_service for h in ranked],
            "logs": [log_line(h) for h in context.log_evidence[:30]],
            "docs": [c.content[:300] for c in context.knowledge_context[:3]],
            "anomaly_scores": {a.service: a.score for a in anomalies.services} if anomalies else {},
        }
        data = await ask_json(self.llm, self.model, load_prompt("reasoner"), json.dumps(payload))  # type: ignore[arg-type]
        by_name = {h.culprit_service: h for h in ranked}
        order = [s for s in data.get("ranking", []) if s in by_name]
        order += [s for s in by_name if s not in order]
        return [by_name[s] for s in order]
