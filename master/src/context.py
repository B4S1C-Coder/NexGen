from __future__ import annotations

import logging

import tiktoken

from nexgen_shared.schemas import KnowledgeResult, LogHit, LogRetrievalResult, RCASynthesisInput

from src.intent import IntentResult


def log_line(hit: LogHit) -> str:
    time = hit.timestamp.strftime("%H:%M:%S") if hit.timestamp else "?"
    return f"{time} {hit.service} {hit.level} {hit.message}"


class ContextAssembler:

    def __init__(self, max_tokens: int = 6000) -> None:
        self.max_tokens = max_tokens
        try:
            self.encoder = tiktoken.get_encoding("cl100k_base")
        except Exception as exc:
            logging.getLogger(__name__).warning("tiktoken unavailable offline, estimating tokens: %s", exc)
            self.encoder = None

    def tokens(self, text: str) -> int:
        if self.encoder is None:
            return max(1, len(text) // 4)
        return len(self.encoder.encode(text))

    def count_tokens(self, hits: list[LogHit]) -> int:
        return sum(self.tokens(log_line(h)) for h in hits)

    def is_context_sufficient(
        self, intent: IntentResult, logs: LogRetrievalResult | None, docs: KnowledgeResult | None
    ) -> bool:
        if intent.logs_needed and (logs is None or not logs.hits):
            return False
        if intent.docs_needed and not intent.logs_needed and (docs is None or not docs.chunks):
            return False
        return True

    def assemble(
        self, query_id: str, question: str, logs: LogRetrievalResult | None, docs: KnowledgeResult | None
    ) -> RCASynthesisInput:
        unique: list[LogHit] = []
        seen: set[tuple[str | None, str | None, str | None]] = set()
        for hit in sorted(logs.hits if logs else [], key=lambda h: h.timestamp.timestamp() if h.timestamp else 0.0):
            key = (hit.service, hit.level, hit.message)
            if key not in seen:
                seen.add(key)
                unique.append(hit)

        kept: list[LogHit] = []
        used = 0
        for hit in unique:
            cost = self.count_tokens([hit])
            if used + cost > self.max_tokens:
                break
            kept.append(hit)
            used += cost

        return RCASynthesisInput(
            query_id=query_id,
            original_query=question,
            log_evidence=kept,
            knowledge_context=docs.chunks if docs else [],
            reasoning_trace=[],
        )
