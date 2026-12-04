from __future__ import annotations

import pytest

from src.compactor import LLMLingua2Compactor, _TAG_PATTERN, _mark_tag_tokens, _tokenise


@pytest.fixture()
def compactor() -> LLMLingua2Compactor:
    return LLMLingua2Compactor(model_name="__nonexistent_model_for_tests__")


LONG_CHUNKS = [
    (
        "The payments service lost connectivity to <IP_ADDR:192.168.1.100> "
        "at 09:57 UTC. Error log shows <TRACE_ID:abc123def456> with status "
        "code 500. The database primary <IP_ADDR:10.0.0.5> was unreachable. "
        "Multiple retries failed over a three-minute window causing cascading "
        "failures across the gateway and auth services."
    ),
    (
        "Runbook procedure: When <ERROR_CODE:ERR_CONN_RESET> occurs trigger "
        "manual failover to db-replica-1 via ops-console. Verify health with "
        "systemctl status postgresql and confirm replication lag below two seconds. "
        "Cross-reference with <TRACE_ID:trace789xyz> in the distributed tracing "
        "dashboard before closing the incident ticket."
    ),
    (
        "Slack discussion thread regarding outage on 2026-04-06. User A reports "
        "seeing connection refused errors in payments service logs. User B confirms "
        "<HASH:d8c05cb> commit deployed thirty minutes prior introduced a config "
        "regression. Path <PATH:/var/log/payments/app.log> shows the exact failure "
        "timestamp. Resolution: revert commit and restart the service pod."
    ),
]


class TestTokenBudget:

    def test_output_within_budget(self, compactor: LLMLingua2Compactor) -> None:
        budget = 30
        result = compactor.compress(LONG_CHUNKS, budget)
        token_count = len(result.split())
        max_allowed = int(budget * 1.05) + 1
        assert token_count <= max_allowed, (
            f"Token count {token_count} exceeds budget {budget} + 5 % "
            f"(max {max_allowed})"
        )

    def test_tight_budget(self, compactor: LLMLingua2Compactor) -> None:
        budget = 10
        result = compactor.compress(LONG_CHUNKS, budget)
        token_count = len(result.split())
        max_allowed = int(budget * 1.05) + 1
        assert token_count <= max_allowed

    def test_generous_budget_returns_all_content(
        self, compactor: LLMLingua2Compactor
    ) -> None:
        budget = 5000
        result = compactor.compress(LONG_CHUNKS, budget)
        full = "\n\n".join(LONG_CHUNKS)
        original_words = set(full.split())
        result_words = set(result.split())
        assert original_words == result_words


class TestTagPreservation:

    def test_trace_ids_preserved(self, compactor: LLMLingua2Compactor) -> None:
        budget = 30
        result = compactor.compress(LONG_CHUNKS, budget)
        assert "<TRACE_ID:abc123def456>" in result
        assert "<TRACE_ID:trace789xyz>" in result

    def test_all_tag_types_preserved(
        self, compactor: LLMLingua2Compactor
    ) -> None:
        budget = 40
        result = compactor.compress(LONG_CHUNKS, budget)

        expected_tags = [
            "<IP_ADDR:192.168.1.100>",
            "<IP_ADDR:10.0.0.5>",
            "<ERROR_CODE:ERR_CONN_RESET>",
            "<HASH:d8c05cb>",
            "<PATH:/var/log/payments/app.log>",
            "<TRACE_ID:abc123def456>",
            "<TRACE_ID:trace789xyz>",
        ]
        for tag in expected_tags:
            assert tag in result, f"Missing tag in output: {tag}"


class TestEdgeCases:

    def test_empty_chunks(self, compactor: LLMLingua2Compactor) -> None:
        assert compactor.compress([], budget_tokens=100) == ""

    def test_single_empty_chunk(self, compactor: LLMLingua2Compactor) -> None:
        assert compactor.compress([""], budget_tokens=100) == ""

    def test_no_tags_still_compresses(
        self, compactor: LLMLingua2Compactor
    ) -> None:
        chunks = ["This is a plain sentence without any special identifiers."]
        result = compactor.compress(chunks, budget_tokens=5)
        assert len(result.split()) <= 6


class TestHelpers:

    def test_mark_tag_tokens(self) -> None:
        tokens = _tokenise("hello <TRACE_ID:abc123> world")
        _mark_tag_tokens(tokens)
        tag_token = tokens[1]
        assert tag_token.is_tag_token is True
        assert tag_token.preserve_probability == 1.0
        assert tokens[0].is_tag_token is False
        assert tokens[2].is_tag_token is False

    def test_tag_regex_matches(self) -> None:
        examples = [
            "<IP_ADDR:192.168.1.1>",
            "<TRACE_ID:abc123>",
            "<HASH:d8c05cb>",
            "<PATH:/var/log/app.log>",
            "<ERROR_CODE:ERR_CONN_RESET>",
        ]
        for tag in examples:
            assert _TAG_PATTERN.search(tag), f"TAG_PATTERN did not match {tag}"
