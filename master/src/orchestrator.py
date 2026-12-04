from __future__ import annotations

import logging
import time
from collections import deque
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

from openai import AsyncOpenAI

from nexgen_shared.schemas import AnomalyReport, RCAReport, UserQuery

from src.context import ContextAssembler
from src.executor import DAGExecutor
from src.fixtures import FixtureBackend
from src.intent import IntentClassifier, IntentResult
from src.planner import DAGPlanner
from src.reasoner import Hypothesis, ReasonerAgent
from src.session import Message, SessionManager, SessionState
from src.settings import Settings
from src.synthesiser import RCASynthesiser
from src.topology import Topology
from src.validator import ValidatorAgent

logger = logging.getLogger(__name__)

ProgressCallback = Callable[[dict[str, Any]], Awaitable[None]]


@dataclass
class RunResult:

    report: RCAReport
    intent: IntentResult
    candidates: list[Hypothesis] = field(default_factory=list)
    accepted: Hypothesis | None = None
    anomalies: AnomalyReport | None = None
    tokens_before: int = 0
    tokens_after: int = 0
    timings_ms: dict[str, float] = field(default_factory=dict)


def low_confidence_report(query_id: str, reason: str) -> RCAReport:
    return RCAReport(
        query_id=query_id,
        root_cause_summary=f"Analysis could not be completed: {reason}",
        confidence=0.0,
        evidence=[],
        recommended_actions=["Check that the Query and RAG services are reachable and the question names a service."],
        reasoning_trace_summary=reason,
        mttr_estimate_minutes=0,
        generated_at=datetime.now(timezone.utc),
    )


class MasterOrchestrator:

    def __init__(self, settings: Settings | None = None) -> None:
        settings = settings or Settings()
        self.settings = settings
        llm = (
            AsyncOpenAI(api_key=settings.openai_api_key or "local", base_url=settings.openai_base_url,
                        max_retries=2, timeout=settings.llm_timeout_seconds)
            if settings.llm_configured
            else None
        )
        model = settings.openai_model_name
        self.llm_enabled = llm is not None
        self.topology = Topology.load(settings.topology_path)
        self.sessions = SessionManager(settings.redis_url, settings.session_ttl_seconds)
        self.intent = IntentClassifier(self.topology.services, llm, model)
        self.planner = DAGPlanner(settings.anomaly_enabled, settings.log_lookback)
        self.fixtures = FixtureBackend() if settings.mock_services else None
        self.executor = DAGExecutor(
            settings.query_service_url,
            settings.rag_service_url,
            fixtures=self.fixtures,
            timeout=settings.http_timeout_seconds,
            telemetry_url=settings.telemetry_service_url,
        )
        self.context = ContextAssembler(settings.max_synthesis_tokens)
        self.reasoner = ReasonerAgent(self.topology.services, llm, model, callers=self.topology.caller_counts())
        self.validator = ValidatorAgent(self.topology)
        self.synthesiser = RCASynthesiser(llm, model)
        self.incidents: deque[dict[str, Any]] = deque(maxlen=settings.incidents_kept)

    async def execute_query(self, query: UserQuery, progress: ProgressCallback | None = None) -> RCAReport:
        try:
            return (await self.run(query, progress)).report
        except Exception as exc:
            logger.exception("Master pipeline failed")
            report = low_confidence_report(query.query_id, f"internal error: {exc}")
            if progress is not None:
                await progress({"stage": "final", "data": report.model_dump(mode="json")})
            return report

    async def run(self, query: UserQuery, progress: ProgressCallback | None = None) -> RunResult:
        timings: dict[str, float] = {}
        start = time.perf_counter()

        def lap(name: str, since: float) -> float:
            now = time.perf_counter()
            timings[name] = round((now - since) * 1000, 1)
            return now

        async def emit(stage: str, **data: Any) -> None:
            if progress is not None:
                await progress({"stage": stage, **data})

        session = await self.sessions.get(query.session_id) or SessionState(session_id=query.session_id)
        session.query_history.append(query)
        session.messages.append(Message(role="user", content=query.raw_text))

        intent = await self.intent.classify(query.raw_text)
        if not intent.index_hints and session.last_index_hints:
            intent.index_hints = list(session.last_index_hints)
            intent.follow_up = True
        session.last_index_hints = list(intent.index_hints)
        graph = self.planner.plan(query, intent, self.topology)
        t = lap("intent_and_plan", start)
        await emit("intent", data=intent.model_dump())
        await emit("planner", data=graph.model_dump())

        logs, docs, anomalies = await self.executor.execute(graph, query.raw_text)
        t = lap("fetch", t)
        await emit("executor", logs=len(logs.hits) if logs else 0, docs=len(docs.chunks) if docs else 0,
                   kql=logs.kql_generated if logs else None,
                   errors=[r.error for r in (logs, docs) if r is not None and r.error])
        if anomalies is not None:
            await emit("anomaly", data=anomalies.model_dump(mode="json"))

        context = self.context.assemble(query.query_id, query.raw_text, logs, docs)
        result = RunResult(
            report=low_confidence_report(query.query_id, "not run"),
            intent=intent,
            anomalies=anomalies,
            tokens_before=self.context.count_tokens(logs.hits if logs else []),
            tokens_after=self.context.count_tokens(context.log_evidence),
        )
        usable_anomalies = anomalies if anomalies is not None and anomalies.status != "failure" else None

        if not self.context.is_context_sufficient(intent, logs, docs):
            errors = [r.error for r in (logs, docs) if r is not None and r.error]
            reason = "; ".join(errors) or "no matching logs or documents were found"
            result.report = low_confidence_report(query.query_id, reason)
        else:
            if intent.logs_needed and not intent.is_quantitative:
                named = [hint.removesuffix("-*") for hint in intent.index_hints]
                result.candidates = await self.reasoner.reason(context, named, usable_anomalies)
                for hypothesis in result.candidates:
                    verdict = self.validator.validate(hypothesis, context)
                    status = "accepted" if verdict.accepted else "rejected"
                    context.reasoning_trace.append(f"{hypothesis.culprit_service}: {status} ({verdict.reason})")
                    if verdict.accepted:
                        result.accepted = hypothesis
                        break
                t = lap("reason_and_validate", t)
                await emit("reasoner", trace=list(context.reasoning_trace),
                           candidates=[h.culprit_service for h in result.candidates])

            result.report = await self.synthesiser.synthesize(
                query.query_id, intent, context, result.accepted, usable_anomalies
            )
            t = lap("synthesis", t)

        session.messages.append(Message(role="assistant", content=result.report.root_cause_summary))
        await self.sessions.put(session)
        lap("total", start)
        result.timings_ms = timings
        result.report.timings_ms = timings
        result.report.kql_generated = logs.kql_generated if logs else None
        self.incidents.appendleft({
            "query_id": query.query_id, "session_id": query.session_id, "question": query.raw_text,
            "asked_at": datetime.now(timezone.utc).isoformat(), "root_cause": result.report.root_cause_service,
            "confidence": result.report.confidence, "summary": result.report.root_cause_summary,
            "latency_ms": timings.get("total"),
        })
        await emit("final", data=result.report.model_dump(mode="json"))
        return result
