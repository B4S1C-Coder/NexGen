from datetime import datetime, timezone
from unittest.mock import AsyncMock, patch

import pytest

from src.intent import IntentResult
from src.reasoner import Hypothesis
from src.synthesiser import RCASynthesiser

RCA_INTENT = IntentResult(logs_needed=True, docs_needed=True)


@pytest.fixture
def db_down() -> Hypothesis:
    return Hypothesis(
        culprit_service="db-primary", symptom_service="payments",
        first_seen=datetime(2026, 9, 14, 9, 56, 58, tzinfo=timezone.utc),
        example_error="database system is shutting down", supporting_logs=2,
    )


def test_confidence_formula(context, db_down):
    assert RCASynthesiser.confidence(context, db_down) == 0.7


async def test_template_report_without_llm(context, db_down):
    report = await RCASynthesiser().synthesize("q1", RCA_INTENT, context, db_down)
    assert report.root_cause_summary.startswith("db-primary is the most likely root cause")
    assert report.recommended_actions == ["Promote db-replica-1", "Restart pools."]
    assert [e.type for e in report.evidence] == ["root_cause", "log", "log", "runbook"]
    assert report.evidence[0].ref == "service:db-primary"
    assert report.mttr_estimate_minutes == 15


async def test_llm_writes_text_but_not_confidence(context, db_down):
    reply = {"summary": "DB went down.", "actions": ["Fail over"], "confidence": 0.99}
    with patch("src.synthesiser.ask_json", AsyncMock(return_value=reply)):
        report = await RCASynthesiser(llm=AsyncMock(), model="m").synthesize("q1", RCA_INTENT, context, db_down)
    assert report.root_cause_summary == "DB went down."
    assert report.recommended_actions == ["Fail over"]
    assert report.confidence == 0.7


async def test_no_accepted_hypothesis_gives_unclear_report(context):
    report = await RCASynthesiser().synthesize("q1", RCA_INTENT, context, None)
    assert "unclear" in report.root_cause_summary


async def test_anomalies_become_evidence(context):
    from nexgen_shared.schemas import AnomalyReport, ServiceAnomaly
    from src.intent import IntentResult
    from src.reasoner import Hypothesis
    from src.synthesiser import RCASynthesiser
    hypothesis = Hypothesis(culprit_service="db-primary", symptom_service="payments", first_seen=None,
                            example_error="down", supporting_logs=2)
    anomalies = AnomalyReport(query_id="q1", status="success", services=[
        ServiceAnomaly(service="db-primary", score=0.9, anomalous_lines=1, total_lines=1, top_templates=["shutting down"])])
    report = await RCASynthesiser().synthesize("q1", IntentResult(logs_needed=True, docs_needed=True), context,
                                               hypothesis, anomalies)
    assert report.root_cause_service == "db-primary"
    assert any(e.type == "anomaly" and "0.90" in e.snippet for e in report.evidence)


async def test_failed_diagnosis_has_zero_confidence(context):
    from src.intent import IntentResult
    from src.synthesiser import RCASynthesiser
    report = await RCASynthesiser().synthesize("q1", IntentResult(logs_needed=True, docs_needed=True), context, None)
    assert report.confidence == 0.0 and report.root_cause_service is None
    count = await RCASynthesiser().synthesize("q1", IntentResult(logs_needed=True, docs_needed=False, is_quantitative=True), context, None)
    assert count.confidence > 0


def test_runbook_answer_is_readable():
    from datetime import datetime, timezone
    from nexgen_shared.schemas import KnowledgeChunk
    from src.synthesiser import SynthesiserText
    chunk = KnowledgeChunk(chunk_id="c", source_type="runbook", source_uri="confluence://runbooks/db-primary-failover",
                           content="Runbook: db-primary connection failures. Check postgres first. Then promote db-replica-1.",
                           authority_tier="A", recency_score=1.0, retrieved_at=datetime.now(timezone.utc))
    summary, steps = SynthesiserText.from_runbook(chunk)
    assert summary == 'According to the runbook "db-primary-failover": Check postgres first.'
    assert steps == ["Then promote db-replica-1."]
