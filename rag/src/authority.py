import math

from src.preprocessor import RankedChunk


class AuthorityScorer:

    def score(self, chunks: list[RankedChunk]) -> list[RankedChunk]:
        scored_chunks: list[RankedChunk] = []

        for chunk in chunks:
            if chunk.cross_encoder_score is not None:
                base = 1.0 / (1.0 + math.exp(-chunk.cross_encoder_score))
            else:
                base = chunk.score

            tier_boost = 1.25 if chunk.metadata.authority_tier == "A" else 1.0
            resolution_boost = 1.15 if chunk.metadata.is_accepted_answer else 1.0
            deprecated_penalty = 0.3 if chunk.metadata.resolution_status == "deprecated" else 1.0
            recency = chunk.metadata.recency_score

            final_score = base * tier_boost * resolution_boost * deprecated_penalty * recency

            new_chunk = RankedChunk(
                chunk_id=chunk.chunk_id,
                content=chunk.content,
                metadata=chunk.metadata,
                score=final_score,
                cross_encoder_score=chunk.cross_encoder_score,
            )
            scored_chunks.append(new_chunk)

        scored_chunks.sort(key=lambda c: c.score, reverse=True)
        return scored_chunks
