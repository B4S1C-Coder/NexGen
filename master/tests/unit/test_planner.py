from datetime import datetime, timezone

import pytest

from nexgen_shared.schemas import UserQuery

from src.intent import IntentResult
from src.planner import DAGPlanner


@pytest.fixture
def query() -> UserQuery:
    return UserQuery(query_id="q1", raw_text="test", session_id="s1", timestamp_utc=datetime.now(timezone.utc))


def test_both_routes_give_four_tasks(query, topology):
    graph = DAGPlanner().plan(query, IntentResult(logs_needed=True, docs_needed=True), topology)
    assert [n.action_type for n in graph.nodes] == ["FETCH_LOGS", "DETECT_ANOMALIES", "FETCH_DOCS", "SYNTHESIZE"]
    assert graph.nodes[1].dependencies == ["fetch_logs"]
    assert graph.nodes[-1].dependencies == ["fetch_logs", "detect_anomalies", "fetch_docs"]


def test_logs_only_without_anomalies(query, topology):
    graph = DAGPlanner(anomalies=False).plan(query, IntentResult(logs_needed=True, docs_needed=False), topology)
    assert [n.action_type for n in graph.nodes] == ["FETCH_LOGS", "SYNTHESIZE"]
    assert graph.nodes[-1].dependencies == ["fetch_logs"]


def test_count_question_skips_anomaly_detection(query, topology):
    intent = IntentResult(logs_needed=True, docs_needed=False, is_quantitative=True)
    assert "DETECT_ANOMALIES" not in [n.action_type for n in DAGPlanner().plan(query, intent, topology).nodes]


def test_time_window_from_question_reaches_log_task(query, topology):
    intent = IntentResult(logs_needed=True, docs_needed=False, time_from="now-2h")
    assert DAGPlanner().plan(query, intent, topology).nodes[0].payload["time_from"] == "now-2h"
    plain = IntentResult(logs_needed=True, docs_needed=False)
    assert DAGPlanner(default_window="now-30m").plan(query, plain, topology).nodes[0].payload["time_from"] == "now-30m"


def test_index_hints_include_called_services(query, topology):
    intent = IntentResult(logs_needed=True, docs_needed=False, index_hints=["payments-*"])
    graph = DAGPlanner().plan(query, intent, topology)
    assert graph.nodes[0].payload["index_hints"] == ["payments-*", "db-primary-*"]


def test_troubleshooting_asks_for_all_problem_logs_downstream(query, topology):
    intent = IntentResult(logs_needed=True, docs_needed=True, index_hints=["gateway-*"])
    payload = DAGPlanner().plan(query, intent, topology).nodes[0].payload
    assert payload["index_hints"] == ["gateway-*", "payments-*", "db-primary-*"]
    assert payload["natural_language"] == "All log events with level WARN or ERROR"


def test_count_question_passes_user_wording(query, topology):
    intent = IntentResult(logs_needed=True, docs_needed=False, is_quantitative=True)
    assert DAGPlanner().plan(query, intent, topology).nodes[0].payload["natural_language"] == "test"
