from __future__ import annotations

import pytest

from src.id_preservation import (
    TechnicalIDPreservationLayer,
    PreservationResult,
    id_reinjected_total,
    _find_best_sentence_index,
)


@pytest.fixture()
def layer() -> TechnicalIDPreservationLayer:
    return TechnicalIDPreservationLayer()


@pytest.fixture(autouse=True)
def _reset_counter() -> None:
    id_reinjected_total.reset()


ORIGINAL_CHUNKS = [
    (
        "The payments service lost connectivity to <IP_ADDR:192.168.1.100> "
        "at 09:57 UTC. Error log shows <TRACE_ID:abc123def456> with status "
        "code 500."
    ),
    (
        "Runbook procedure: When <ERROR_CODE:ERR_CONN_RESET> occurs trigger "
        "manual failover. Cross-reference with <TRACE_ID:trace789xyz> in the "
        "distributed tracing dashboard."
    ),
]


class TestReinjection:

    def test_stripped_trace_id_reinjected(
        self, layer: TechnicalIDPreservationLayer
    ) -> None:
        compressed = (
            "The payments service lost connectivity to <IP_ADDR:192.168.1.100> "
            "at 09:57 UTC. Runbook procedure: When <ERROR_CODE:ERR_CONN_RESET> "
            "occurs trigger manual failover. Cross-reference with "
            "<TRACE_ID:trace789xyz> in the distributed tracing dashboard."
        )

        result = layer.verify_and_reinject(ORIGINAL_CHUNKS, compressed)

        assert "<TRACE_ID:abc123def456>" in result.text
        assert result.total_reinjections == 1
        assert "<TRACE_ID:abc123def456>" in result.reinjected_tags

    def test_multiple_stripped_tags_reinjected(
        self, layer: TechnicalIDPreservationLayer
    ) -> None:
        compressed = (
            "The payments service lost connectivity to <IP_ADDR:192.168.1.100> "
            "at 09:57 UTC. Runbook procedure: When <ERROR_CODE:ERR_CONN_RESET> "
            "occurs trigger manual failover."
        )

        result = layer.verify_and_reinject(ORIGINAL_CHUNKS, compressed)

        assert "<TRACE_ID:abc123def456>" in result.text
        assert "<TRACE_ID:trace789xyz>" in result.text
        assert result.total_reinjections == 2

    def test_all_tags_present_no_reinjection(
        self, layer: TechnicalIDPreservationLayer
    ) -> None:
        compressed = (
            "The payments service <IP_ADDR:192.168.1.100> "
            "<TRACE_ID:abc123def456> <ERROR_CODE:ERR_CONN_RESET> "
            "<TRACE_ID:trace789xyz> dashboard."
        )

        result = layer.verify_and_reinject(ORIGINAL_CHUNKS, compressed)

        assert result.total_reinjections == 0
        assert result.reinjected_tags == []
        assert result.text == compressed


class TestPrometheusCounter:

    def test_counter_increments_on_reinjection(
        self, layer: TechnicalIDPreservationLayer
    ) -> None:
        compressed = "Some compressed text without any tags."

        assert id_reinjected_total.value == 0
        layer.verify_and_reinject(ORIGINAL_CHUNKS, compressed)
        assert id_reinjected_total.value == 4

    def test_counter_does_not_increment_when_no_reinjection(
        self, layer: TechnicalIDPreservationLayer
    ) -> None:
        compressed = (
            "<IP_ADDR:192.168.1.100> <TRACE_ID:abc123def456> "
            "<ERROR_CODE:ERR_CONN_RESET> <TRACE_ID:trace789xyz>"
        )

        layer.verify_and_reinject(ORIGINAL_CHUNKS, compressed)
        assert id_reinjected_total.value == 0

    def test_counter_accumulates_across_calls(
        self, layer: TechnicalIDPreservationLayer
    ) -> None:
        compressed1 = "No tags here."
        compressed2 = "Also no tags here."

        layer.verify_and_reinject(ORIGINAL_CHUNKS, compressed1)
        first_value = id_reinjected_total.value
        assert first_value == 4

        layer.verify_and_reinject(ORIGINAL_CHUNKS, compressed2)
        assert id_reinjected_total.value == 8


class TestEdgeCases:

    def test_empty_compressed_text(
        self, layer: TechnicalIDPreservationLayer
    ) -> None:
        result = layer.verify_and_reinject(ORIGINAL_CHUNKS, "")
        assert result.text == ""
        assert result.total_reinjections == 0

    def test_empty_original_chunks(
        self, layer: TechnicalIDPreservationLayer
    ) -> None:
        result = layer.verify_and_reinject([], "Some compressed text.")
        assert result.text == "Some compressed text."
        assert result.total_reinjections == 0

    def test_chunks_without_tags(
        self, layer: TechnicalIDPreservationLayer
    ) -> None:
        plain_chunks = ["Just a plain document.", "No special identifiers."]
        result = layer.verify_and_reinject(plain_chunks, "Compressed plain text.")
        assert result.text == "Compressed plain text."
        assert result.total_reinjections == 0


class TestHelpers:

    def test_find_best_sentence_for_trace_id(self) -> None:
        sentences = [
            "The payments service failed.",
            "Check the trace logs in the dashboard.",
            "Restart the pod.",
        ]
        idx = _find_best_sentence_index(sentences, "<TRACE_ID:abc123>")
        assert idx == 1

    def test_find_best_sentence_fallback_to_last(self) -> None:
        sentences = [
            "Nothing related here.",
            "Also unrelated content.",
        ]
        idx = _find_best_sentence_index(sentences, "<HASH:d8c05cb>")
        assert idx == len(sentences) - 1
