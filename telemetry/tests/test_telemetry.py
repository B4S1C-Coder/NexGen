from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, patch

import numpy as np
import pytest
from fastapi.testclient import TestClient

from nexgen_shared.schemas import LogHit
from src.anomaly import LiveDetector, PCADetector, count_matrix, prf
from src.drain import Drain, mask
from src.es import index_name, nest
from src.forecast import evaluate, holt, threshold
from src.parsers import detect_format, parse_lines


def test_mask_replaces_variables():
    assert mask("blk_-123 from 10.0.0.1:50010 took 35ms") == "<BLK> from <IP> took <NUM>"


def test_drain_groups_same_event_and_keeps_different_verbs_apart():
    drain = Drain()
    a, _ = drain.add("PacketResponder 1 for block blk_1 terminating")
    b, created = drain.add("PacketResponder 2 for block blk_2 terminating")
    c, _ = drain.add("PacketResponder 0 for block blk_3 Interrupted.")
    assert a.cluster_id == b.cluster_id and not created
    assert c.cluster_id != a.cluster_id


def test_drain_roundtrip(tmp_path):
    drain = Drain()
    for i in range(5):
        drain.add(f"user {i} logged in")
    drain.save(tmp_path / "t.json")
    loaded = Drain.load(tmp_path / "t.json")
    assert loaded.total == 5 and loaded.match("user 9 logged in") is not None


def test_rarity_orders_common_below_rare():
    drain = Drain()
    for _ in range(50):
        common, _ = drain.add("heartbeat ok")
    rare, _ = drain.add("disk failure on sda")
    assert drain.rarity(common) == 0.0 < drain.rarity(rare)


@pytest.mark.parametrize("line, fmt, service, level", [
    ('{"@timestamp":"2026-09-14T10:00:00Z","level":"error","service":"payments","msg":"boom"}', "json", "payments", "ERROR"),
    ("2026-09-14T10:00:00Z ERROR payments connection refused to db-primary:5432", "nexgen", "payments", "ERROR"),
    ("081109 203615 148 INFO dfs.DataNode$PacketResponder: PacketResponder 1 for block blk_38 terminating", "hdfs", "hdfs", "INFO"),
    ("- 1117838570 2005.06.03 R02-M1-N0 2005-06-03-15.42.50.675872 R02-M1-N0 RAS KERNEL INFO cache parity error corrected", "bgl", "bgl", "INFO"),
    ("Sep 14 10:00:01 web-1 nginx[812]: upstream timed out while reading response", "syslog", "nginx", "ERROR"),
    ('10.0.0.5 - - [14/Sep/2026:10:00:00 +0000] "GET /pay HTTP/1.1" 502 120', "access", "web", "ERROR"),
])
def test_parsers(line, fmt, service, level):
    detected, records = parse_lines([line])
    assert detected == fmt
    assert records[0]["service.name"] == service
    assert records[0]["log.level"] == level


def test_unknown_format_still_produces_records():
    fmt, records = parse_lines(["something odd happened, request failed"], service="x")
    assert fmt == "generic" and records[0]["log.level"] == "ERROR" and records[0]["service.name"] == "x"


def test_detect_format_majority_vote():
    lines = ["2026-09-14T10:00:00Z INFO api started"] * 3 + ["garbage"]
    assert detect_format(lines) == "nexgen"


def test_live_detector_flags_rare_severe_service_first():
    t0 = datetime(2026, 9, 14, 10, tzinfo=timezone.utc)
    hits = [LogHit(timestamp=t0 + timedelta(seconds=i), service="api", level="INFO", message="GET /health 200")
            for i in range(30)]
    hits.append(LogHit(timestamp=t0 + timedelta(seconds=40), service="db-primary", level="FATAL",
                       message="PANIC: could not write to file pg_wal"))
    report = LiveDetector(Drain()).report("q1", hits)
    assert report.services[0].service == "db-primary"
    assert report.services[0].onset == t0 + timedelta(seconds=40)
    assert report.services[-1].anomalous_lines == 0


def test_pca_detector_finds_outlier():
    rng = np.random.default_rng(0)
    base = rng.normal(size=(200, 1)) @ np.ones((1, 6)) + rng.normal(scale=0.05, size=(200, 6))
    outlier = np.array([[0, 5, -5, 0, 5, -5]])
    model = PCADetector().fit(base)
    assert model.predict(outlier)[0] == 1
    assert model.predict(base).mean() < 0.05


def test_count_matrix_and_prf():
    X, vocab = count_matrix([[1, 1, 2], [3]])
    assert vocab == [1, 2, 3] and X.tolist() == [[2, 1, 0], [0, 0, 1]]
    assert prf(np.array([1, 0, 1]), np.array([1, 1, 0]))["f1"] == 0.5


def test_forecast_spike_and_trend():
    assert holt([1, 2, 3, 4, 5])[1] > 0
    assert threshold([0] * 20) == 5.0
    spike = evaluate("payments", [1] * 20 + [1, 2, 40])
    assert spike and spike[0].kind == "spike" and spike[0].severity == "critical"
    rising = evaluate("auth", [0] * 10 + [0, 1, 1, 2, 2, 3, 3, 4], horizon_minutes=30)
    assert rising and rising[0].kind == "trend" and rising[0].eta_minutes
    assert evaluate("quiet", [1] * 30) == []


def test_es_helpers():
    assert index_name("Auth Service") == "auth-service-logs"
    assert nest({"@timestamp": "t", "service.name": "a", "log.level": "ERROR"}) == {
        "@timestamp": "t", "service": {"name": "a"}, "log": {"level": "ERROR"}}


@pytest.fixture
def client(tmp_path, monkeypatch):
    monkeypatch.setenv("TEMPLATE_STORE_PATH", str(tmp_path / "templates.json"))
    monkeypatch.setenv("WATCH_ENABLED", "false")
    with patch("src.main.LogStore") as store_cls:
        store = store_cls.return_value
        store.bulk = AsyncMock(side_effect=lambda records: {"payments-logs": len(records)})
        store.ping = AsyncMock(return_value=True)
        store.close = AsyncMock()
        store.timeline = AsyncMock(return_value={"times": [], "series": {}})
        from src.main import app
        with TestClient(app) as c:
            yield c, store


def test_ingest_enriches_and_bulk_loads(client):
    c, store = client
    body = {"lines": ["2026-09-14T10:00:00Z ERROR payments connection refused to db-primary:5432",
                      "2026-09-14T10:00:01Z INFO payments request ok"]}
    response = c.post("/ingest", json=body)
    assert response.status_code == 200, response.text
    data = response.json()
    assert data["records"] == 2 and data["format"] == "nexgen" and data["new_templates"] == 2
    sent = store.bulk.call_args.args[0]
    assert {"log.template", "log.template_id", "log.anomaly_score"} <= set(sent[0])
    assert c.get("/templates").json()[0]["max_level"] == "ERROR"


def test_ingest_file_and_events(client):
    c, _ = client
    up = c.post("/ingest/file", files={"file": ("orders.log", b"Sep 14 10:00:01 h orders[1]: failed to reserve stock\n")})
    assert up.status_code == 200 and up.json()["records"] == 1
    ev = c.post("/ingest/events", json=[{"message": "2026-09-14T10:00:00Z WARN gateway slow upstream"}])
    assert ev.status_code == 200 and ev.json()["format"] == "logstash"


def test_detect_endpoint(client):
    c, _ = client
    hits = [{"timestamp": "2026-09-14T10:00:00Z", "service": "redis-cache", "level": "ERROR", "message": "OOM command not allowed"}]
    report = c.post("/detect", json={"query_id": "q", "hits": hits}).json()
    assert report["services"][0]["service"] == "redis-cache"


def test_forecast_endpoint_and_health(client):
    c, _ = client
    assert c.post("/forecast", json={"service": "x", "counts": [0] * 20 + [0, 0, 30]}).json()[0]["kind"] == "spike"
    assert c.get("/health").json()["elasticsearch"] is True
