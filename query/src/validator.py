from __future__ import annotations

import re
from dataclasses import dataclass

from .kql_dsl import KQLSyntaxError, parse_kql
from .schema_linker import SchemaContext


@dataclass
class ValidationResult:

    valid: bool
    errors: list[str]
    kql: str


class KQLValidator:

    def validate(
        self,
        kql: str,
        schema_ctx: SchemaContext | None = None,
    ) -> ValidationResult:
        kql = kql.strip()
        errors: list[str] = []
        masked = _mask_quoted(kql)

        if not kql:
            return ValidationResult(
                valid=False,
                errors=["KQL string is empty."],
                kql=kql,
            )

        paren_error = _check_balanced(masked)
        if paren_error:
            errors.append(paren_error)

        double_op_error = _check_double_operators(masked)
        if double_op_error:
            errors.append(double_op_error)

        boundary_error = _check_boundary_operators(masked)
        if boundary_error:
            errors.append(boundary_error)

        colon_errors = _check_colon_values(masked)
        errors.extend(colon_errors)

        if schema_ctx is not None:
            field_errors = _check_field_names(masked, schema_ctx)
            errors.extend(field_errors)

        if not errors:
            try:
                parse_kql(kql)
            except KQLSyntaxError as exc:
                errors.append(str(exc))

        return ValidationResult(
            valid=len(errors) == 0,
            errors=errors,
            kql=kql,
        )


def _mask_quoted(kql: str) -> str:
    return re.sub(r'"(?:\\.|[^"\\])*"|\'(?:\\.|[^\'\\])*\'', lambda m: m.group()[0] + "x" * (len(m.group()) - 2) + m.group()[-1], kql)


def _check_balanced(kql: str) -> str | None:
    stack: list[tuple[str, int]] = []
    pairs = {"(": ")", "{": "}"}
    closing = set(pairs.values())

    for i, char in enumerate(kql):
        if char in pairs:
            stack.append((char, i))
        elif char in closing:
            if not stack:
                return f"Unexpected closing '{char}' at position {i}."
            expected_open = [k for k, v in pairs.items() if v == char][0]
            if stack[-1][0] != expected_open:
                return (
                    f"Mismatched bracket: opened with '{stack[-1][0]}' "
                    f"at position {stack[-1][1]} but closed with '{char}' "
                    f"at position {i}."
                )
            stack.pop()

    if stack:
        unclosed = stack[-1]
        return f"Unclosed '{unclosed[0]}' at position {unclosed[1]}."
    return None


def _check_double_operators(kql: str) -> str | None:
    pattern = re.compile(
        r"\b(AND\s+AND|OR\s+OR|NOT\s+NOT|AND\s+OR|OR\s+AND)\b",
        re.IGNORECASE,
    )
    matches = list(pattern.finditer(kql))
    if not matches:
        return None
    if len(matches) == 1:
        m = matches[0]
        return (
            f"Double or conflicting boolean operator: "
            f"'{m.group()}' at position {m.start()}."
        )
    details = ", ".join(
        f"'{m.group()}' at position {m.start()}" for m in matches
    )
    return f"Multiple double/conflicting boolean operators found: {details}."


def _check_boundary_operators(kql: str) -> str | None:
    start_pattern = re.compile(r"^\s*(AND|OR)\s+", re.IGNORECASE)
    if start_pattern.match(kql):
        return "KQL expression starts with a boolean operator (AND/OR)."

    end_pattern = re.compile(r"\s+(AND|OR|NOT)\s*$", re.IGNORECASE)
    if end_pattern.search(kql):
        return "KQL expression ends with a boolean operator (AND/OR/NOT)."

    return None


def _check_colon_values(kql: str) -> list[str]:
    errors = []
    pattern = re.compile(
        r"([\w.@]+)\s*:\s*(?=AND\b|OR\b|NOT\b|$)",
        re.IGNORECASE,
    )
    for match in pattern.finditer(kql):
        field = match.group(1)
        if field.upper() in {"AND", "OR", "NOT"}:
            continue
        errors.append(
            f"Field '{field}' has a colon but no value at position {match.start()}."
        )
    return errors


def _check_field_names(kql: str, schema_ctx: SchemaContext) -> list[str]:
    known_fields = {f.name for f in schema_ctx.relevant_fields}
    if not known_fields:
        return []

    errors = []
    field_pattern = re.compile(r"([\w.@]+)\s*[:<>!=]")
    seen: set[str] = set()

    for match in field_pattern.finditer(kql):
        field_name = match.group(1)
        if field_name.upper() in {"AND", "OR", "NOT", "NOW"}:
            continue
        if field_name in seen:
            continue
        seen.add(field_name)

        if field_name not in known_fields:
            sample = sorted(known_fields)[:5]
            errors.append(
                f"Field '{field_name}' not found in schema. "
                f"Sample known fields: {sample}."
            )
    return errors