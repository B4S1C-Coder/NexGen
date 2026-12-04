from __future__ import annotations

import pytest

from src.kql_dsl import kql_to_dsl


class TestEmptyAndMatchAll:

    def test_empty_string_returns_match_all(self) -> None:
        result = kql_to_dsl("")
        assert result == {"query": {"match_all": {}}}

    def test_whitespace_only_returns_match_all(self) -> None:
        result = kql_to_dsl("   ")
        assert result == {"query": {"match_all": {}}}


class TestTermQueries:

    def test_quoted_string_produces_term_query(self) -> None:
        result = kql_to_dsl('service.name: "payments"')
        assert result["query"] == {"term": {"service.name": "payments"}}

    def test_unquoted_string_produces_match_query(self) -> None:
        result = kql_to_dsl("message: timeout")
        assert result["query"] == {"match": {"message": "timeout"}}

    def test_exists_wildcard_produces_exists_query(self) -> None:
        result = kql_to_dsl("trace.id: *")
        assert result["query"] == {"exists": {"field": "trace.id"}}

    def test_at_symbol_field_name_supported(self) -> None:
        result = kql_to_dsl('@timestamp: "2026-04-01"')
        assert "term" in result["query"]
        assert "@timestamp" in result["query"]["term"]


class TestRangeQueries:

    def test_greater_than_or_equal(self) -> None:
        result = kql_to_dsl("http.status_code >= 400")
        assert result["query"] == {
            "range": {"http.status_code": {"gte": "400"}}
        }

    def test_less_than_or_equal(self) -> None:
        result = kql_to_dsl("http.status_code <= 499")
        assert result["query"] == {
            "range": {"http.status_code": {"lte": "499"}}
        }

    def test_less_than(self) -> None:
        result = kql_to_dsl("http.status_code < 500")
        assert result["query"] == {
            "range": {"http.status_code": {"lt": "500"}}
        }

    def test_greater_than(self) -> None:
        result = kql_to_dsl("http.response_time_ms > 5000")
        assert result["query"] == {
            "range": {"http.response_time_ms": {"gt": "5000"}}
        }

    def test_date_math_no_quotes(self) -> None:
        result = kql_to_dsl("@timestamp >= now-1h")
        assert result["query"] == {
            "range": {"@timestamp": {"gte": "now-1h"}}
        }

    def test_date_math_thirty_minutes(self) -> None:
        result = kql_to_dsl("@timestamp >= now-30m")
        assert result["query"] == {
            "range": {"@timestamp": {"gte": "now-30m"}}
        }

    def test_date_math_start_of_day(self) -> None:
        result = kql_to_dsl("@timestamp >= now/d")
        assert result["query"] == {
            "range": {"@timestamp": {"gte": "now/d"}}
        }


class TestBooleanOperators:

    def test_and_produces_bool_must(self) -> None:
        result = kql_to_dsl('service.name: "auth" AND log.level: "ERROR"')
        query = result["query"]
        assert "bool" in query
        assert "must" in query["bool"]
        assert len(query["bool"]["must"]) == 2

    def test_or_produces_bool_should(self) -> None:
        result = kql_to_dsl('log.level: "ERROR" OR log.level: "WARN"')
        query = result["query"]
        assert "bool" in query
        assert "should" in query["bool"]
        assert len(query["bool"]["should"]) == 2

    def test_not_produces_bool_must_not(self) -> None:
        result = kql_to_dsl('NOT log.level: "DEBUG"')
        query = result["query"]
        assert "bool" in query
        assert "must_not" in query["bool"]

    def test_three_and_clauses(self) -> None:
        result = kql_to_dsl(
            'service.name: "payments" AND log.level: "ERROR"'
            ' AND @timestamp >= now-30m'
        )
        query = result["query"]
        assert len(query["bool"]["must"]) == 3


class TestTermSets:

    def test_term_set_two_values(self) -> None:
        result = kql_to_dsl('log.level: ("ERROR" OR "WARN")')
        assert result["query"] == {
            "terms": {"log.level": ["ERROR", "WARN"]}
        }

    def test_term_set_three_values(self) -> None:
        result = kql_to_dsl('http.method: ("GET" OR "POST" OR "DELETE")')
        query = result["query"]
        assert "terms" in query
        assert len(query["terms"]["http.method"]) == 3


class TestWildcardAndExists:

    def test_trailing_wildcard_produces_wildcard_query(self) -> None:
        result = kql_to_dsl("service.name: pay*")
        assert result["query"] == {
            "wildcard": {"service.name": {"value": "pay*"}}
        }

    def test_field_exists_check(self) -> None:
        result = kql_to_dsl("trace.id: *")
        assert result["query"] == {"exists": {"field": "trace.id"}}


class TestParenthesesAndPrecedence:

    def test_parenthesised_group_or_with_and(self) -> None:
        result = kql_to_dsl(
            '(service.name: "auth" AND log.level: "ERROR")'
            ' OR service.name: "gateway"'
        )
        query = result["query"]
        assert "bool" in query
        assert "should" in query["bool"]

    def test_and_binds_tighter_than_or(self) -> None:
        result = kql_to_dsl(
            'service.name: "auth" AND log.level: "ERROR"'
            ' OR service.name: "gateway"'
        )
        query = result["query"]
        assert "bool" in query
        assert "should" in query["bool"]

    def test_not_with_parenthesised_expression(self) -> None:
        result = kql_to_dsl(
            'NOT (service.name: "auth" AND log.level: "DEBUG")'
        )
        query = result["query"]
        assert "bool" in query
        assert "must_not" in query["bool"]


class TestNestedFieldQueries:

    def test_nested_field_produces_nested_query(self) -> None:
        result = kql_to_dsl('user:{ first: "Alice" AND last: "White" }')
        query = result["query"]
        assert "nested" in query
        assert query["nested"]["path"] == "user"

    def test_nested_query_contains_inner_bool(self) -> None:
        result = kql_to_dsl('user:{ first: "Alice" AND last: "White" }')
        inner = result["query"]["nested"]["query"]
        assert "bool" in inner
        assert "must" in inner["bool"]


class TestCaseInsensitiveOperators:

    def test_lowercase_and_works(self) -> None:
        result = kql_to_dsl('service.name: "auth" and log.level: "ERROR"')
        assert "bool" in result["query"]
        assert "must" in result["query"]["bool"]

    def test_lowercase_or_works(self) -> None:
        result = kql_to_dsl('log.level: "ERROR" or log.level: "WARN"')
        assert "bool" in result["query"]
        assert "should" in result["query"]["bool"]

    def test_lowercase_not_works(self) -> None:
        result = kql_to_dsl('not log.level: "DEBUG"')
        assert "bool" in result["query"]
        assert "must_not" in result["query"]["bool"]


class TestComplexRealisticQueries:

    def test_service_and_level_and_timestamp(self) -> None:
        result = kql_to_dsl(
            'service.name: "payments" AND http.status_code: 500'
            ' AND @timestamp >= now-30m'
        )
        query = result["query"]
        assert "bool" in query
        assert len(query["bool"]["must"]) == 3

    def test_status_code_range_4xx(self) -> None:
        result = kql_to_dsl(
            "http.status_code >= 400 AND http.status_code < 500"
        )
        query = result["query"]
        assert "bool" in query
        must = query["bool"]["must"]
        assert len(must) == 2
        assert all("range" in clause for clause in must)

    def test_term_set_with_timestamp(self) -> None:
        result = kql_to_dsl(
            'log.level: ("ERROR" OR "WARN") AND @timestamp >= now-2h'
        )
        query = result["query"]
        assert "bool" in query
        assert "must" in query["bool"]


class TestFallbackBehavior:

    def test_bare_text_falls_back_to_multi_match(self) -> None:
        result = kql_to_dsl("timeout")
        assert result["query"] == {
            "multi_match": {"query": "timeout", "fields": ["*"]}
        }

class TestQuotedStringsAreOpaque:
    def test_operator_words_inside_quotes_do_not_split(self) -> None:
        result = kql_to_dsl('message: "connector OR operator AND more"')
        assert result["query"] == {"term": {"message": "connector OR operator AND more"}}

    def test_brackets_inside_quotes_are_literal(self) -> None:
        result = kql_to_dsl('message: "a (b" AND log.level: "ERROR"')
        assert result["query"]["bool"]["must"][0] == {"term": {"message": "a (b"}}

    def test_text_fields_use_phrase_match(self) -> None:
        result = kql_to_dsl('message: "connection refused"', text_fields={"message"})
        assert result["query"] == {"match_phrase": {"message": "connection refused"}}

    def test_star_alone_matches_everything(self) -> None:
        assert kql_to_dsl("*")["query"] == {"match_all": {}}

    def test_nested_fields_get_full_path(self) -> None:
        inner = kql_to_dsl('user:{ first: "Alice" }')["query"]["nested"]["query"]
        assert inner == {"term": {"user.first": "Alice"}}

    def test_invalid_query_raises_in_strict_parser(self) -> None:
        import pytest
        from src.kql_dsl import KQLSyntaxError, parse_kql
        with pytest.raises(KQLSyntaxError):
            parse_kql('service.name: "a" AND (log.level: "b"')
