from unittest.mock import AsyncMock, patch

from src.reasoner import ReasonerAgent

SERVICES = ["db-primary", "gateway", "notifications", "payments"]


async def test_rules_rank_by_first_problem_time(context):
    ranked = await ReasonerAgent(SERVICES).reason(context, ["payments"])
    assert [h.culprit_service for h in ranked] == ["notifications", "db-primary", "payments", "gateway"]
    db = ranked[1]
    assert db.symptom_service == "payments"
    assert db.supporting_logs == 2


async def test_tie_prefers_service_that_is_not_the_symptom(hit, context):
    context.log_evidence = [hit("10:00:00", "payments", "ERROR", "Connection refused: db-primary:5432")]
    ranked = await ReasonerAgent(SERVICES).reason(context, ["payments"])
    assert ranked[0].culprit_service == "db-primary"


async def test_symptom_defaults_to_noisiest_service(hit, context):
    reasoner = ReasonerAgent(SERVICES)
    assert reasoner.pick_symptom(context, []) in SERVICES
    context.log_evidence.append(hit("09:58:00", "gateway", "ERROR", "again"))
    assert reasoner.pick_symptom(context, []) == "gateway"


async def test_llm_can_only_reorder_known_candidates(context):
    reasoner = ReasonerAgent(SERVICES, llm=AsyncMock(), model="m")
    reply = {"ranking": ["db-primary", "made-up-service", "payments"]}
    with patch("src.reasoner.ask_json", AsyncMock(return_value=reply)):
        ranked = await reasoner.reason(context, ["payments"])
    assert [h.culprit_service for h in ranked] == ["db-primary", "payments", "notifications", "gateway"]


async def test_llm_failure_keeps_rule_order(context):
    reasoner = ReasonerAgent(SERVICES, llm=AsyncMock(), model="m")
    with patch("src.reasoner.ask_json", AsyncMock(side_effect=ValueError("bad json"))):
        ranked = await reasoner.reason(context, ["payments"])
    assert ranked[0].culprit_service == "notifications"


def test_errors_outrank_earlier_warnings(hit):
    from nexgen_shared.schemas import RCASynthesisInput
    from src.reasoner import ReasonerAgent
    context = RCASynthesisInput(query_id="q", original_query="q", knowledge_context=[], reasoning_trace=[], log_evidence=[
        hit("10:10:00", "redis-cache", "WARN", "Slow log: GET took 140ms"),
        hit("10:15:40", "db-primary", "ERROR", "terminating connection"),
        hit("10:15:42", "gateway", "ERROR", "upstream returned 502"),
    ])
    ranked = ReasonerAgent(["redis-cache", "db-primary", "gateway"]).candidates(context, "gateway")
    assert [h.culprit_service for h in ranked][:2] == ["db-primary", "gateway"]


def test_anomaly_score_breaks_ties(hit):
    from nexgen_shared.schemas import AnomalyReport, RCASynthesisInput, ServiceAnomaly
    from src.reasoner import ReasonerAgent
    context = RCASynthesisInput(query_id="q", original_query="q", knowledge_context=[], reasoning_trace=[], log_evidence=[
        hit("10:00:00", "auth-service", "ERROR", "token cache miss"),
        hit("10:00:00", "redis-cache", "ERROR", "OOM command not allowed"),
    ])
    report = AnomalyReport(query_id="q", status="success", services=[
        ServiceAnomaly(service="redis-cache", score=0.95, anomalous_lines=1, total_lines=1),
        ServiceAnomaly(service="auth-service", score=0.2, anomalous_lines=0, total_lines=1),
    ])
    ranked = ReasonerAgent(["auth-service", "redis-cache"]).candidates(context, "gateway", report)
    assert ranked[0].culprit_service == "redis-cache"


def test_tie_goes_to_service_deeper_in_call_graph(hit):
    from nexgen_shared.schemas import RCASynthesisInput
    from src.reasoner import ReasonerAgent
    from src.topology import Topology
    topo = Topology({"orders": {"dependencies": ["payments"]}, "payments": {"dependencies": ["auth-service"]},
                     "auth-service": {"dependencies": []}})
    context = RCASynthesisInput(query_id="q", original_query="q", knowledge_context=[], reasoning_trace=[], log_evidence=[
        hit("08:06:10", "auth-service", "WARN", "Client payments exceeded token quota"),
        hit("08:06:11", "payments", "ERROR", "auth-service /validate returned 429"),
        hit("08:06:12", "orders", "ERROR", "upstream payments returned 429"),
    ])
    agent = ReasonerAgent(topo.services, callers=topo.caller_counts())
    assert agent.candidates(context, "orders")[0].culprit_service == "auth-service"
    assert topo.caller_counts() == {"auth-service": 2, "orders": 0, "payments": 1}
