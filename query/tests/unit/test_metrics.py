from __future__ import annotations

from fastapi.testclient import TestClient

from src.main import app

client = TestClient(app)


class TestMetricsEndpoint:

    def test_metrics_returns_200(self) -> None:
        response = client.get("/metrics")
        assert response.status_code == 200

    def test_metrics_contains_metric_names(self) -> None:
        body = client.get("/metrics").text
        assert "nexgen_query_latency_seconds" in body
        assert "nexgen_query_refinement_attempts_total" in body
        assert "nexgen_schema_cache_age_seconds" in body
        