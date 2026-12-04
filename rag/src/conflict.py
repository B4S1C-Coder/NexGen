from __future__ import annotations

import itertools
import logging
from dataclasses import dataclass

from sentence_transformers import CrossEncoder

from .preprocessor import RankedChunk
from .settings import Settings


_CONTRADICTION_LABEL = 0


@dataclass(slots=True)
class ConflictPair:

    chunk_i: RankedChunk
    chunk_j: RankedChunk
    confidence: float
    label: str = "contradiction"


class ConflictDetector:

    def __init__(self, settings: Settings) -> None:
        try:
            self._model = CrossEncoder(settings.nli_model, max_length=512)
        except Exception as exc:
            logging.getLogger(__name__).warning("NLI model unavailable, conflict check disabled: %s", exc)
            self._model = None
        self._threshold = settings.conflict_confidence_threshold

    def detect_conflicts(self, chunks: list[RankedChunk]) -> list[ConflictPair]:
        if len(chunks) < 2 or self._model is None:
            return []

        pairs: list[tuple[RankedChunk, RankedChunk]] = list(
            itertools.combinations(chunks, 2)
        )

        sentence_pairs: list[list[str]] = [
            [pair[0].content, pair[1].content] for pair in pairs
        ]

        scores = self._model.predict(sentence_pairs, apply_softmax=True)

        conflicts: list[ConflictPair] = []
        for (chunk_i, chunk_j), score_row in zip(pairs, scores, strict=True):
            contradiction_confidence = float(score_row[_CONTRADICTION_LABEL])
            if contradiction_confidence > self._threshold:
                conflicts.append(
                    ConflictPair(
                        chunk_i=chunk_i,
                        chunk_j=chunk_j,
                        confidence=contradiction_confidence,
                    )
                )

        return conflicts
