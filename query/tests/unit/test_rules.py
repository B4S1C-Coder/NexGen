import pytest

from src.kql_dsl import kql_to_dsl
from src.rules import rule_based_kql
from src.schema_linker import FieldMeta, SchemaContext
from src.validator import KQLValidator

FIELDS = ["@timestamp", "service.name", "log.level", "message", "trace.id", "http.status_code"]


def ctx(indices=("payments-logs", "gateway-logs", "auth-service-logs")) -> SchemaContext:
    return SchemaContext(
        selected_indices=list(indices),
        relevant_fields=[FieldMeta(name=n, es_type="keyword") for n in FIELDS],
    )


@pytest.mark.parametrize("question, expected", [
    ("All log events with level WARN or ERROR", 'log.level: ("ERROR" OR "WARN")'),
    ("show errors from payments in the last 15 minutes",
     'service.name: "payments" AND log.level: "ERROR" AND @timestamp >= now-15m'),
    ("count 5xx responses on the gateway", 'service.name: "gateway" AND http.status_code >= 500 AND http.status_code < 600'),
    ("find logs for trace id abc123def", 'trace.id: "abc123def"'),
    ('logs mentioning "connection refused" today', 'message: "connection refused" AND @timestamp >= now/d'),
    ("everything", "*"),
])
def test_rule_based_kql(question, expected):
    assert rule_based_kql(question, ctx()) == expected


@pytest.mark.parametrize("question", [
    "All log events with level WARN or ERROR",
    "show fatal errors from auth in the past 2 hours",
    "count 503 responses on payments",
])
def test_rule_output_is_valid_and_translatable(question):
    kql = rule_based_kql(question, ctx())
    assert KQLValidator().validate(kql, ctx()).valid
    assert "query" in kql_to_dsl(kql)
