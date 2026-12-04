from __future__ import annotations

import re
from dataclasses import dataclass


class KQLSyntaxError(ValueError):
    pass


@dataclass
class Token:
    kind: str
    value: str
    pos: int


_TOKEN_RE = re.compile(
    r"""
    (?P<WS>\s+)
  | (?P<QUOTED>"(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*')
  | (?P<OP>>=|<=|>|<)
  | (?P<LPAREN>\()
  | (?P<RPAREN>\))
  | (?P<LBRACE>\{)
  | (?P<RBRACE>\})
  | (?P<COLON>:)
  | (?P<WORD>[^\s()"'{}<>:]+)
    """,
    re.VERBOSE,
)
_KEYWORDS = {"AND", "OR", "NOT"}
_RANGE = {">=": "gte", "<=": "lte", ">": "gt", "<": "lt"}


def tokenize(kql: str) -> list[Token]:
    tokens: list[Token] = []
    pos = 0
    while pos < len(kql):
        match = _TOKEN_RE.match(kql, pos)
        if match is None:
            raise KQLSyntaxError(f"Unexpected character {kql[pos]!r} at position {pos}.")
        kind = match.lastgroup or ""
        value = match.group()
        if kind == "QUOTED":
            value = re.sub(r"\\(.)", r"\1", value[1:-1])
        elif kind == "WORD" and value.upper() in _KEYWORDS:
            kind = value.upper()
        if kind != "WS":
            tokens.append(Token(kind, value, match.start()))
        pos = match.end()
    return tokens


class _Parser:
    def __init__(self, kql: str, text_fields: set[str]) -> None:
        self.tokens = tokenize(kql)
        self.i = 0
        self.text_fields = text_fields
        self.prefix = ""

    def peek(self, offset: int = 0) -> Token | None:
        j = self.i + offset
        return self.tokens[j] if j < len(self.tokens) else None

    def take(self, kind: str) -> Token:
        token = self.peek()
        if token is None or token.kind != kind:
            where = f"at position {token.pos}" if token else "at end of query"
            raise KQLSyntaxError(f"Expected {kind} {where}.")
        self.i += 1
        return token

    def at(self, *kinds: str) -> bool:
        token = self.peek()
        return token is not None and token.kind in kinds

    def parse(self) -> dict:
        if not self.tokens:
            return {"match_all": {}}
        query = self.expr()
        if self.peek() is not None:
            raise KQLSyntaxError(f"Unexpected {self.peek().value!r} at position {self.peek().pos}.")
        return query

    def expr(self) -> dict:
        parts = [self.and_()]
        while self.at("OR"):
            self.i += 1
            parts.append(self.and_())
        return parts[0] if len(parts) == 1 else {"bool": {"should": parts, "minimum_should_match": 1}}

    def and_(self) -> dict:
        parts = [self.not_()]
        while self.at("AND"):
            self.i += 1
            parts.append(self.not_())
        return parts[0] if len(parts) == 1 else {"bool": {"must": parts}}

    def not_(self) -> dict:
        if self.at("NOT"):
            self.i += 1
            return {"bool": {"must_not": [self.not_()]}}
        return self.primary()

    def primary(self) -> dict:
        if self.at("LPAREN"):
            self.i += 1
            inner = self.expr()
            self.take("RPAREN")
            return inner
        token = self.peek()
        if token is None:
            raise KQLSyntaxError("Expected a clause at end of query.")
        nxt = self.peek(1)
        if token.kind == "WORD" and nxt is not None and nxt.kind in ("COLON", "OP"):
            return self.field_clause()
        if token.kind in ("WORD", "QUOTED"):
            words = []
            while self.at("WORD", "QUOTED"):
                words.append(self.tokens[self.i].value)
                self.i += 1
            if words == ["*"]:
                return {"match_all": {}}
            return {"multi_match": {"query": " ".join(words), "fields": ["*"]}}
        raise KQLSyntaxError(f"Unexpected {token.value!r} at position {token.pos}.")

    def field_clause(self) -> dict:
        field = self.prefix + self.take("WORD").value
        if self.at("OP"):
            op = self.take("OP").value
            if not self.at("WORD", "QUOTED"):
                raise KQLSyntaxError(f"Range on '{field}' has no value.")
            value = self.tokens[self.i].value
            self.i += 1
            return {"range": {field: {_RANGE[op]: value}}}
        self.take("COLON")
        if self.at("LBRACE"):
            self.i += 1
            path = field.split(".")[0]
            saved, self.prefix = self.prefix, field + "."
            inner = self.expr()
            self.prefix = saved
            self.take("RBRACE")
            return {"nested": {"path": path, "query": inner}}
        if self.at("LPAREN"):
            return self.value_group(field)
        if self.at("QUOTED"):
            return self.leaf(field, self.take("QUOTED").value, quoted=True)
        if not self.at("WORD"):
            raise KQLSyntaxError(f"Field '{field}' has a colon but no value.")
        words = []
        while self.at("WORD") and not (self.peek(1) and self.peek(1).kind in ("COLON", "OP")):
            words.append(self.take("WORD").value)
        if not words:
            raise KQLSyntaxError(f"Field '{field}' has a colon but no value.")
        return self.leaf(field, " ".join(words), quoted=False)

    def value_group(self, field: str) -> dict:
        self.take("LPAREN")
        values, ops = [], set()
        while True:
            if self.at("QUOTED", "WORD"):
                values.append(self.tokens[self.i].value)
                self.i += 1
            else:
                raise KQLSyntaxError(f"Expected a value in the list for '{field}'.")
            if self.at("OR", "AND"):
                ops.add(self.tokens[self.i].kind)
                self.i += 1
                continue
            break
        self.take("RPAREN")
        if ops == {"AND"}:
            return {"bool": {"must": [self.leaf(field, v, quoted=True) for v in values]}}
        if field in self.text_fields:
            return {"bool": {"should": [self.leaf(field, v, True) for v in values], "minimum_should_match": 1}}
        return {"terms": {field: values}} if len(values) > 1 else self.leaf(field, values[0], True)

    def leaf(self, field: str, value: str, quoted: bool) -> dict:
        if not quoted and value == "*":
            return {"exists": {"field": field}}
        if not quoted and "*" in value:
            return {"wildcard": {field: {"value": value}}}
        if quoted:
            if field in self.text_fields:
                return {"match_phrase": {field: value}}
            return {"term": {field: value}}
        return {"match": {field: value}}


def parse_kql(kql: str, text_fields: set[str] | None = None) -> dict:
    return _Parser(kql.strip(), text_fields or set()).parse()


def kql_to_dsl(kql: str, text_fields: set[str] | None = None) -> dict:
    try:
        return {"query": parse_kql(kql, text_fields)}
    except KQLSyntaxError:
        return {"query": {"simple_query_string": {"query": kql, "default_operator": "and"}}}
