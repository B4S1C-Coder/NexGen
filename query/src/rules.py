from __future__ import annotations

import re

from .schema_linker import SchemaContext

UNITS = {"s": "s", "sec": "s", "second": "s", "m": "m", "min": "m", "minute": "m",
         "h": "h", "hr": "h", "hour": "h", "d": "d", "day": "d", "w": "w", "week": "w"}

LEVELS = [
    (r"\b(warn\w* or errors?|errors? or warn\w*|problems?|issues?|anomal\w*)\b", ["ERROR", "WARN"]),
    (r"\b(fatal|critical|panic)\b", ["FATAL", "CRITICAL"]),
    (r"\berrors?\b|\bfail\w*\b|\bexceptions?\b", ["ERROR"]),
    (r"\bwarn\w*\b", ["WARN"]),
    (r"\bdebug\b", ["DEBUG"]),
    (r"\binfo\b", ["INFO"]),
]


def _field(schema: SchemaContext, *candidates: str) -> str | None:
    names = {f.name for f in schema.relevant_fields}
    if not names:
        return candidates[0]
    return next((c for c in candidates if c in names), None)


def _services(schema: SchemaContext) -> list[str]:
    out = []
    for index in schema.selected_indices:
        name = re.sub(r"[-_](logs?|\d{4}.*)$", "", index)
        if name and not name.startswith("."):
            out.append(name)
    return out


def rule_based_kql(natural_language: str, schema: SchemaContext) -> str:
    text = natural_language.lower()
    clauses: list[str] = []

    service_field = _field(schema, "service.name", "service")
    named = [s for s in _services(schema) if re.search(rf"\b{re.escape(s.split('-')[0])}", text)]
    if service_field and named and len(named) < len(schema.selected_indices) + 1:
        values = " OR ".join(f'"{s}"' for s in dict.fromkeys(named))
        clauses.append(f"{service_field}: ({values})" if len(named) > 1 else f"{service_field}: {values}")

    level_field = _field(schema, "log.level", "level")
    if level_field:
        for pattern, levels in LEVELS:
            if re.search(pattern, text):
                values = " OR ".join(f'"{v}"' for v in levels)
                clauses.append(f"{level_field}: ({values})" if len(levels) > 1 else f"{level_field}: {values}")
                break

    status_field = _field(schema, "http.status_code", "http.response.status_code", "status")
    status = re.search(r"\b([45])(\d\d|xx)s?\b", text)
    if status_field and status:
        if status.group(2) == "xx":
            low = int(status.group(1)) * 100
            clauses.append(f"{status_field} >= {low} AND {status_field} < {low + 100}")
        else:
            clauses.append(f"{status_field}: {status.group(1)}{status.group(2)}")

    trace = re.search(r"trace(?:[ _.-]?id)?\s*[:=]?\s*([a-z0-9-]{6,})", text)
    trace_field = _field(schema, "trace.id", "trace_id")
    if trace and trace_field:
        clauses.append(f'{trace_field}: "{trace.group(1)}"')

    message_field = _field(schema, "message")
    if message_field:
        for phrase in re.findall(r'"([^"]+)"|\'([^\']+)\'', natural_language):
            value = (phrase[0] or phrase[1]).replace('"', "")
            clauses.append(f'{message_field}: "{value}"')

    window = re.search(r"(?:last|past|previous)\s+(\d+)?\s*(sec|second|min|minute|hr|hour|day|week|[smhdw])s?\b", text)
    if window:
        amount = window.group(1) or "1"
        clauses.append(f"@timestamp >= now-{amount}{UNITS[window.group(2)]}")
    elif re.search(r"\btoday\b", text):
        clauses.append("@timestamp >= now/d")

    return " AND ".join(clauses) or "*"
