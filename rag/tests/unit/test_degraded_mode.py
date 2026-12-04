from datetime import datetime, timezone
from unittest.mock import patch

from src.compactor import LLMLingua2Compactor
from src.conflict import ConflictDetector
from src.main import _connectors
from src.preprocessor import ChunkMetadata, RankedChunk
from src.reranker import CrossEncoderReranker
from src.settings import Settings


def chunk(cid: str, text: str) -> RankedChunk:
    meta = ChunkMetadata(
        chunk_id=cid, doc_id=cid, source_type="runbook", source_uri=f"doc://{cid}", authority_tier="A",
        created_at=datetime.now(timezone.utc), resolution_status="resolved", is_accepted_answer=True,
        recency_score=1.0,
    )
    return RankedChunk(chunk_id=cid, content=text, metadata=meta, score=0.5)


@patch("src.reranker.CrossEncoder", side_effect=OSError("offline"))
def test_reranker_falls_back_to_lexical_scores(_):
    reranker = CrossEncoderReranker(Settings())
    ranked = reranker.rerank("redis out of memory", [chunk("a", "disk is full"), chunk("b", "redis OOM: out of memory")])
    assert ranked[0].chunk_id == "b"


@patch("src.conflict.CrossEncoder", side_effect=OSError("offline"))
def test_conflict_detection_disabled_without_model(_):
    assert ConflictDetector(Settings()).detect_conflicts([chunk("a", "x"), chunk("b", "y")]) == []


def test_compactor_without_model_keeps_budget_and_tags():
    compactor = LLMLingua2Compactor.__new__(LLMLingua2Compactor)
    compactor._model_available = False
    text = "Restart the pool. " * 40 + "Check <TRACE_ID:abc123> now."
    out = compactor.compress([text], budget_tokens=20)
    assert "<TRACE_ID:abc123>" in out
    assert len(out.split()) <= 25


def test_placeholder_tokens_do_not_register_connectors():
    settings = Settings(JIRA_BASE_URL="https://x.atlassian.net", JIRA_API_TOKEN="changeme", SLACK_BOT_TOKEN="xoxb-real")
    assert set(_connectors(settings)) == {"local_file", "slack"}
