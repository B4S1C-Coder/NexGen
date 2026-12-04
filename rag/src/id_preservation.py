from __future__ import annotations

import logging
import re
from dataclasses import dataclass, field

logger = logging.getLogger(__name__)

_TAG_PATTERN = re.compile(r"<(?:IP_ADDR|TRACE_ID|HASH|PATH|ERROR_CODE):[^>]+>")


class _Counter:

    def __init__(self, name: str, description: str = "") -> None:
        self.name = name
        self.description = description
        self._value: int = 0

    def inc(self, amount: int = 1) -> None:
        self._value += amount

    @property
    def value(self) -> int:
        return self._value

    def reset(self) -> None:
        self._value = 0


id_reinjected_total = _Counter(
    name="nexgen_rag_id_reinjected_total",
    description="Total number of technical IDs re-injected after compression.",
)


@dataclass(slots=True)
class PreservationResult:

    text: str
    reinjected_tags: list[str] = field(default_factory=list)
    total_reinjections: int = 0


class TechnicalIDPreservationLayer:

    def verify_and_reinject(
        self,
        original_chunks: list[str],
        compressed_text: str,
    ) -> PreservationResult:
        if not compressed_text:
            return PreservationResult(text=compressed_text)

        original_tags = self._extract_tags(original_chunks)

        if not original_tags:
            return PreservationResult(text=compressed_text)

        missing_tags = [
            tag for tag in original_tags if tag not in compressed_text
        ]

        if not missing_tags:
            return PreservationResult(text=compressed_text)

        result_text = self._reinject_tags(compressed_text, missing_tags)

        count = len(missing_tags)
        id_reinjected_total.inc(count)

        for tag in missing_tags:
            logger.warning(
                "Technical ID re-injected after compression: %s", tag
            )

        return PreservationResult(
            text=result_text,
            reinjected_tags=missing_tags,
            total_reinjections=count,
        )

    @staticmethod
    def _extract_tags(chunks: list[str]) -> list[str]:
        seen: set[str] = set()
        tags: list[str] = []
        for chunk in chunks:
            for match in _TAG_PATTERN.finditer(chunk):
                tag = match.group()
                if tag not in seen:
                    seen.add(tag)
                    tags.append(tag)
        return tags

    @staticmethod
    def _reinject_tags(text: str, missing_tags: list[str]) -> str:
        sentences = re.split(r"(?<=[.!?\n])\s+", text)
        if not sentences:
            return text + " " + " ".join(missing_tags)

        for tag in missing_tags:
            best_idx = _find_best_sentence_index(sentences, tag)
            sentences[best_idx] = sentences[best_idx].rstrip() + " " + tag

        return " ".join(s for s in sentences if s.strip())


def _find_best_sentence_index(sentences: list[str], tag: str) -> int:
    inner_match = re.match(r"<(\w+):(.+)>", tag)
    if not inner_match:
        return len(sentences) - 1

    tag_type = inner_match.group(1).lower()
    tag_value = inner_match.group(2).lower()

    keywords: set[str] = set()
    keywords.update(tag_type.split("_"))
    keywords.update(re.split(r"[.:/_\-]", tag_value))
    keywords.discard("")

    best_idx = len(sentences) - 1
    best_score = 0

    for idx, sentence in enumerate(sentences):
        s_lower = sentence.lower()
        score = sum(1 for kw in keywords if kw in s_lower)
        if score > best_score:
            best_score = score
            best_idx = idx

    return best_idx
