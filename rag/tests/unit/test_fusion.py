from datetime import datetime

from src.fusion import WRRFFusion
from src.preprocessor import ChunkMetadata, RankedChunk
from src.settings import Settings


def test_classify_query():
    fusion = WRRFFusion(Settings(wrrf_k=60))

    w_d, w_s = fusion.classify_query("how do I configure the payments service?")
    assert w_d == 0.7
    assert w_s == 0.3

    w_d, w_s = fusion.classify_query("why am I getting ERR_PAYMENT_FAILED?")
    assert w_d == 0.3
    assert w_s == 0.7

    w_d, w_s = fusion.classify_query("payments fail")
    assert w_d == 0.5
    assert w_s == 0.5


def test_fuse():
    fusion = WRRFFusion(Settings(wrrf_k=60))

    meta = ChunkMetadata(
        chunk_id="",
        doc_id="",
        source_type="runbook",
        source_uri="",
        authority_tier="A",
        created_at=datetime.utcnow(),
        resolution_status="resolved",
        is_accepted_answer=True,
        recency_score=1.0,
    )

    dense = [
        RankedChunk(chunk_id="c1", content="chunk 1", metadata=meta, score=1.0),
        RankedChunk(chunk_id="c2", content="chunk 2", metadata=meta, score=0.8),
    ]

    sparse = [
        RankedChunk(chunk_id="c2", content="chunk 2", metadata=meta, score=5.0),
        RankedChunk(chunk_id="c3", content="chunk 3", metadata=meta, score=3.0),
    ]

    fused = fusion.fuse(dense, sparse, w_dense=0.5, w_sparse=0.5)

    assert len(fused) == 3


    assert fused[0].chunk_id == "c2"
    assert fused[1].chunk_id == "c1"
    assert fused[2].chunk_id == "c3"
