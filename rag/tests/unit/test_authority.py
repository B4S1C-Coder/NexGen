from datetime import datetime, timezone

from src.authority import AuthorityScorer
from src.preprocessor import ChunkMetadata, RankedChunk


def _mock_metadata(tier: str, status: str, accepted: bool) -> ChunkMetadata:
    return ChunkMetadata(
        chunk_id="",
        doc_id="",
        source_type="slack",
        source_uri="",
        authority_tier=tier,
        created_at=datetime.now(timezone.utc),
        resolution_status=status,
        is_accepted_answer=accepted,
        recency_score=1.0,
    )


def test_authority_scoring():
    scorer = AuthorityScorer()

    base_score = 10.0

    chunk_b = RankedChunk(
        chunk_id="tier-b",
        content="",
        metadata=_mock_metadata("B", "open", False),
        score=base_score,
    )

    chunk_a = RankedChunk(
        chunk_id="tier-a",
        content="",
        metadata=_mock_metadata("A", "resolved", False),
        score=base_score,
    )

    chunk_accepted = RankedChunk(
        chunk_id="tier-b-accepted",
        content="",
        metadata=_mock_metadata("B", "resolved", True),
        score=base_score,
    )

    chunk_deprecated = RankedChunk(
        chunk_id="deprecated",
        content="",
        metadata=_mock_metadata("A", "deprecated", False),
        score=base_score,
    )

    chunks = [chunk_deprecated, chunk_b, chunk_a, chunk_accepted]
    scored = scorer.score(chunks)


    assert len(scored) == 4
    
    assert scored[0].chunk_id == "tier-a"
    assert scored[1].chunk_id == "tier-b-accepted"
    assert scored[2].chunk_id == "tier-b"
    assert scored[3].chunk_id == "deprecated"

    assert scored[0].score == 12.5
    assert scored[1].score == 11.5
    assert scored[2].score == 10.0
    assert scored[3].score == 3.75


def test_boost_still_helps_when_cross_encoder_score_is_negative():
    tier_a = RankedChunk(chunk_id="a", content="", metadata=_mock_metadata("A", "resolved", False),
                         score=0.01, cross_encoder_score=-8.0)
    tier_b = RankedChunk(chunk_id="b", content="", metadata=_mock_metadata("B", "resolved", False),
                         score=0.01, cross_encoder_score=-8.0)

    scored = AuthorityScorer().score([tier_b, tier_a])

    assert [c.chunk_id for c in scored] == ["a", "b"]
    assert all(0 < c.score < 1 for c in scored)
