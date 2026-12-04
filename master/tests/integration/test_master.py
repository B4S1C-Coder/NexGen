from datetime import datetime, timezone

import pytest
from fastapi.testclient import TestClient

from src.main import app


@pytest.fixture
def client(monkeypatch):
    monkeypatch.setenv("MOCK_SERVICES", "true")
    monkeypatch.setenv("OPENAI_API_KEY", "")
    monkeypatch.setenv("REDIS_URL", "redis://localhost:1/0")
    monkeypatch.setenv("TELEMETRY_SERVICE_URL", "http://localhost:1")
    monkeypatch.setenv("OPENAI_BASE_URL", "https://api.groq.com/openai/v1")
    with TestClient(app) as c:
        yield c


def test_query_finds_root_cause_and_saves_session(client):
    body = {
        "query_id": "q1",
        "raw_text": "Why is the payments service throwing 500s?",
        "session_id": "s1",
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
    }
    report = client.post("/query", json=body).json()
    assert report["root_cause_summary"].startswith("db-primary")
    assert report["confidence"] > 0
    assert report["evidence"]
    assert "notifications: rejected ([E008]" in report["reasoning_trace_summary"]

    session = client.get("/session/s1").json()
    assert [m["role"] for m in session["messages"]] == ["user", "assistant"]


def test_unknown_session_is_404(client):
    assert client.get("/session/missing").status_code == 404


def parse_sse(text: str) -> list[tuple[str, dict]]:
    import json
    events = []
    for block in text.strip().split("\n\n"):
        lines = dict(line.split(": ", 1) for line in block.splitlines() if ": " in line)
        events.append((lines["event"], json.loads(lines["data"])))
    return events


def test_stream_emits_every_stage_then_report(client):
    response = client.post("/query/stream", json={"question": "Why is the payments service throwing 500s?"})
    assert response.status_code == 200
    events = parse_sse(response.text)
    stages = [name for name, _ in events]
    assert stages[0] == "start" and stages[-1] == "final"
    assert {"intent", "planner", "executor", "reasoner"} <= set(stages)
    final = events[-1][1]["data"]
    assert final["root_cause_service"] == "db-primary"
    assert final["timings_ms"]["total"] >= 0


def test_follow_up_reuses_previous_services(client):
    first = client.post("/query/stream", json={"question": "Why is the payments service throwing 500s?", "session_id": "f1"})
    assert first.status_code == 200
    follow = parse_sse(client.post("/query/stream", json={"question": "and why did it start?", "session_id": "f1"}).text)
    intent = next(data for name, data in follow if name == "intent")["data"]
    assert intent["follow_up"] is True and intent["index_hints"][0] == "payments-*"


def test_incidents_and_dashboard(client):
    client.post("/query/stream", json={"question": "Why is the payments service throwing 500s?"})
    incidents = client.get("/incidents").json()
    assert incidents[0]["root_cause"] == "db-primary"
    status = client.get("/dashboard/status").json()
    assert status["mock_services"] is True and status["services"]["telemetry"]["up"] is False
    timeline = client.get("/dashboard/timeline").json()
    assert timeline["demo"] is True and "db-primary" in timeline["series"]
    assert client.get("/dashboard/alerts").json() == []
    assert "gateway" in client.get("/topology").json()
