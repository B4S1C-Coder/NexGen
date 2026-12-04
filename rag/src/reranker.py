import logging
import re

from sentence_transformers import CrossEncoder

from src.preprocessor import RankedChunk
from src.settings import Settings


class CrossEncoderReranker:

    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        try:
            self.model = CrossEncoder(settings.cross_encoder_model, max_length=512)
        except Exception as exc:
            logging.getLogger(__name__).warning("cross-encoder unavailable, using lexical scores: %s", exc)
            self.model = None

    def rerank(self, query: str, chunks: list[RankedChunk]) -> list[RankedChunk]:
        if not chunks:
            return []

        pairs = [[query, chunk.content] for chunk in chunks]

        scores = self.model.predict(pairs) if self.model is not None else [lexical_score(query, c.content) for c in chunks]

        reranked_chunks: list[RankedChunk] = []
        for chunk, score in zip(chunks, scores, strict=True):
            reranked_chunk = RankedChunk(
                chunk_id=chunk.chunk_id,
                content=chunk.content,
                metadata=chunk.metadata,
                score=chunk.score,
                cross_encoder_score=float(score),
            )
            reranked_chunks.append(reranked_chunk)

        reranked_chunks.sort(key=lambda c: c.cross_encoder_score or 0.0, reverse=True)
        
        threshold = self.settings.min_relevance_score
        if threshold is None:
            return reranked_chunks
        return [c for c in reranked_chunks if (c.cross_encoder_score or 0.0) >= threshold]


def lexical_score(query: str, text: str) -> float:
    terms = set(re.findall(r"[a-z0-9_.-]{3,}", query.lower()))
    if not terms:
        return -10.0
    hits = sum(1 for t in terms if t in text.lower())
    return 10.0 * hits / len(terms) - 8.0
