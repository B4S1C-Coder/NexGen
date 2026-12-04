from __future__ import annotations

import pytest

from src.validator import (
    KQLValidator,
    ValidationResult,
    _check_balanced,
    _check_boundary_operators,
    _check_colon_values,
    _check_double_operators,
    _check_field_names,
)
from src.schema_linker import FieldMeta, SchemaContext


def make_schema_ctx(field_names: list[str]) -> SchemaContext:
    return SchemaContext(
        selected_indices=["logs-*"],
        relevant_fields=[FieldMeta(name=n, es_type="keyword") for n in field_names],
        time_field="@timestamp",
        max_result_size=500,
    )


class TestValidationResult:

    def test_valid_result_has_no_errors(self) -> None:
        result = ValidationResult(valid=True, errors=[], kql="service.name: *")
        assert result.valid is True
        assert result.errors == []

    def test_invalid_result_has_errors(self) -> None:
        result = ValidationResult(valid=False, errors=["some error"], kql="")
        assert result.valid is False
        assert len(result.errors) >= 1


class TestValidatorHappyPath:

    def test_simple_term_query_is_valid(self) -> None:
        result = KQLValidator().validate('service.name: "payments"')
        assert result.valid is True
        assert result.errors == []

    def test_boolean_and_query_is_valid(self) -> None:
        result = KQLValidator().validate(
            'service.name: "auth" AND log.level: "ERROR"'
        )
        assert result.valid is True

    def test_three_clause_and_query_is_valid(self) -> None:
        result = KQLValidator().validate(
            'service.name: "payments" AND log.level: "ERROR" AND @timestamp >= now-30m'
        )
        assert result.valid is True

    def test_term_set_is_valid(self) -> None:
        result = KQLValidator().validate('log.level: ("ERROR" OR "WARN")')
        assert result.valid is True

    def test_quoted_value_with_spaces_is_valid(self) -> None:
        result = KQLValidator().validate('message: "connection refused"')
        assert result.valid is True

    def test_date_math_range_is_valid(self) -> None:
        result = KQLValidator().validate("@timestamp >= now-1h")
        assert result.valid is True

    def test_exists_wildcard_is_valid(self) -> None:
        result = KQLValidator().validate("trace.id: *")
        assert result.valid is True

    def test_not_prefix_is_valid(self) -> None:
        result = KQLValidator().validate('NOT log.level: "DEBUG"')
        assert result.valid is True


class TestEmptyStringCheck:

    def test_empty_string_is_invalid(self) -> None:
        result = KQLValidator().validate("")
        assert result.valid is False
        assert any("empty" in e.lower() for e in result.errors)

    def test_whitespace_only_is_invalid(self) -> None:
        result = KQLValidator().validate("   ")
        assert result.valid is False


class TestBalancedParentheses:

    def test_unclosed_paren_is_invalid(self) -> None:
        error = _check_balanced('log.level: ("ERROR" OR "WARN"')
        assert error is not None
        assert "Unclosed" in error

    def test_unexpected_closing_paren_is_invalid(self) -> None:
        error = _check_balanced('log.level: "ERROR")')
        assert error is not None
        assert "Unexpected" in error

    def test_balanced_parens_returns_none(self) -> None:
        error = _check_balanced('log.level: ("ERROR" OR "WARN")')
        assert error is None

    def test_nested_balanced_parens_returns_none(self) -> None:
        error = _check_balanced('(service.name: "auth" AND (log.level: "ERROR"))')
        assert error is None


class TestDoubleOperators:

    def test_and_and_is_invalid(self) -> None:
        error = _check_double_operators('service.name: "auth" AND AND log.level: "ERROR"')
        assert error is not None
        assert "AND AND" in error or "AND" in error

    def test_or_or_is_invalid(self) -> None:
        error = _check_double_operators('log.level: "ERROR" OR OR log.level: "WARN"')
        assert error is not None

    def test_valid_and_returns_none(self) -> None:
        error = _check_double_operators('service.name: "auth" AND log.level: "ERROR"')
        assert error is None

    def test_multiple_double_operators_all_reported(self) -> None:
        error = _check_double_operators(
            'service.name: "a" AND AND log.level: "b" OR OR trace.id: *'
        )
        assert error is not None
        assert "AND AND" in error
        assert "OR OR" in error


class TestBoundaryOperators:

    def test_starts_with_and_is_invalid(self) -> None:
        error = _check_boundary_operators('AND service.name: "auth"')
        assert error is not None

    def test_ends_with_or_is_invalid(self) -> None:
        error = _check_boundary_operators('service.name: "auth" OR')
        assert error is not None

    def test_valid_expression_returns_none(self) -> None:
        error = _check_boundary_operators('service.name: "auth" AND log.level: "ERROR"')
        assert error is None

    def test_not_at_start_is_valid(self) -> None:
        error = _check_boundary_operators('NOT log.level: "DEBUG"')
        assert error is None


class TestColonWithoutValue:

    def test_field_colon_and_is_invalid(self) -> None:
        errors = _check_colon_values('service.name: AND log.level: "ERROR"')
        assert len(errors) >= 1
        assert "service.name" in errors[0]

    def test_valid_colon_expression_no_errors(self) -> None:
        errors = _check_colon_values('service.name: "payments"')
        assert errors == []

    def test_quoted_value_not_flagged(self) -> None:
        errors = _check_colon_values('message: "connection refused"')
        assert errors == []

    def test_wildcard_value_not_flagged(self) -> None:
        errors = _check_colon_values("trace.id: *")
        assert errors == []


class TestFieldNameValidation:

    def test_known_field_passes(self) -> None:
        ctx = make_schema_ctx(["service.name", "log.level"])
        errors = _check_field_names('service.name: "auth"', ctx)
        assert errors == []

    def test_unknown_field_produces_error(self) -> None:
        ctx = make_schema_ctx(["service.name", "log.level"])
        errors = _check_field_names('nonexistent.field: "value"', ctx)
        assert len(errors) >= 1
        assert "nonexistent.field" in errors[0]

    def test_empty_schema_skips_check(self) -> None:
        ctx = make_schema_ctx([])
        errors = _check_field_names('any.field: "value"', ctx)
        assert errors == []

    def test_unknown_field_reported_only_once(self) -> None:
        ctx = make_schema_ctx(["log.level"])
        errors = _check_field_names(
            'unknown.field: "a" AND unknown.field: "b"', ctx
        )
        assert len(errors) == 1

def test_operators_inside_quotes_are_not_flagged() -> None:
    from src.validator import KQLValidator
    result = KQLValidator().validate('message: "AND AND OR (" AND log.level: "ERROR"')
    assert result.valid, result.errors


def test_parser_catches_what_regex_checks_miss() -> None:
    from src.validator import KQLValidator
    result = KQLValidator().validate('service.name: "a" log.level >= ')
    assert not result.valid
