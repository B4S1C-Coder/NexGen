from __future__ import annotations

import pytest

from src.schema_linker import FieldMeta, SchemaContext, SchemaLinker
from nexgen_shared.errors import E001SchemaLinkingFailure


def linker_with_cache(cache: dict[str, list[FieldMeta]]) -> SchemaLinker:
    linker = SchemaLinker()
    linker._cache = cache
    return linker


class TestExtractFields:

    def test_simple_flat_field_extracted(self) -> None:
        linker = SchemaLinker()
        props = {"service_name": {"type": "keyword"}}
        fields = linker._extract_fields(props)
        assert len(fields) == 1
        assert fields[0].name == "service_name"
        assert fields[0].es_type == "keyword"
        assert fields[0].is_nested is False

    def test_nested_field_marked_is_nested_true(self) -> None:
        linker = SchemaLinker()
        props = {
            "http": {
                "type": "nested",
                "properties": {"status_code": {"type": "integer"}},
            }
        }
        fields = linker._extract_fields(props)
        http_field = next(f for f in fields if f.name == "http")
        assert http_field.is_nested is True
        assert http_field.nested_path == "http"

    def test_child_of_nested_field_inherits_nested_path(self) -> None:
        linker = SchemaLinker()
        props = {
            "http": {
                "type": "nested",
                "properties": {"status_code": {"type": "integer"}},
            }
        }
        fields = linker._extract_fields(props)
        child = next(f for f in fields if f.name == "http.status_code")
        assert child.nested_path == "http"
        assert child.is_nested is False

    def test_dot_notation_applied_to_nested_children(self) -> None:
        linker = SchemaLinker()
        props = {
            "user": {
                "type": "object",
                "properties": {"id": {"type": "keyword"}},
            }
        }
        fields = linker._extract_fields(props)
        names = [f.name for f in fields]
        assert "user.id" in names

    def test_deeply_nested_field_name_is_correct(self) -> None:
        linker = SchemaLinker()
        props = {
            "a": {
                "type": "object",
                "properties": {
                    "b": {
                        "type": "object",
                        "properties": {
                            "c": {"type": "keyword"}
                        },
                    }
                },
            }
        }
        fields = linker._extract_fields(props)
        names = [f.name for f in fields]
        assert "a.b.c" in names


class TestMatchIndices:

    def test_exact_name_matches(self) -> None:
        linker = linker_with_cache(
            {"payments-2026": [FieldMeta("service.name", "keyword")]}
        )
        assert "payments-2026" in linker._match_indices(["payments-2026"])

    def test_wildcard_matches_versioned_index(self) -> None:
        linker = linker_with_cache(
            {
                "payments-2026.04": [FieldMeta("service.name", "keyword")],
                "auth-2026.04": [FieldMeta("log.level", "keyword")],
            }
        )
        matched = linker._match_indices(["payments-*"])
        assert "payments-2026.04" in matched
        assert "auth-2026.04" not in matched

    def test_no_matching_hint_returns_empty(self) -> None:
        linker = linker_with_cache(
            {"payments-2026": [FieldMeta("service.name", "keyword")]}
        )
        assert linker._match_indices(["nonexistent-*"]) == []

    def test_multiple_hints_can_match_multiple_indices(self) -> None:
        linker = linker_with_cache(
            {
                "payments-2026": [FieldMeta("service.name", "keyword")],
                "auth-2026": [FieldMeta("log.level", "keyword")],
            }
        )
        matched = linker._match_indices(["payments-*", "auth-*"])
        assert "payments-2026" in matched
        assert "auth-2026" in matched


class TestLink:

    @pytest.mark.asyncio
    async def test_raises_e001_when_cache_is_empty(self) -> None:
        linker = SchemaLinker()
        with pytest.raises(E001SchemaLinkingFailure):
            await linker.link("show errors", ["logs-*"], {})

    @pytest.mark.asyncio
    async def test_returns_schema_context_instance(self) -> None:
        linker = linker_with_cache(
            {"payments-2026": [FieldMeta("service.name", "keyword")]}
        )
        result = await linker.link("show payment errors", ["payments-*"], {})
        assert isinstance(result, SchemaContext)

    @pytest.mark.asyncio
    async def test_matched_index_in_selected_indices(self) -> None:
        linker = linker_with_cache(
            {
                "payments-2026": [FieldMeta("service.name", "keyword")],
                "auth-2026": [FieldMeta("log.level", "keyword")],
            }
        )
        result = await linker.link("show payment errors", ["payments-*"], {})
        assert "payments-2026" in result.selected_indices
        assert "auth-2026" not in result.selected_indices

    @pytest.mark.asyncio
    async def test_falls_back_to_all_indices_when_no_hint_matches(
        self,
    ) -> None:
        linker = linker_with_cache(
            {
                "payments-2026": [FieldMeta("service.name", "keyword")],
                "auth-2026": [FieldMeta("log.level", "keyword")],
            }
        )
        result = await linker.link("show errors", ["nonexistent-*"], {})
        assert len(result.selected_indices) == 2

    @pytest.mark.asyncio
    async def test_known_fields_from_request_merged_in(self) -> None:
        linker = linker_with_cache(
            {"payments-2026": [FieldMeta("service.name", "keyword")]}
        )
        result = await linker.link(
            "show errors",
            ["payments-*"],
            {"known_fields": ["custom.field"], "value_samples": {}},
        )
        names = [f.name for f in result.relevant_fields]
        assert "custom.field" in names

    @pytest.mark.asyncio
    async def test_fields_deduplicated_across_indices(self) -> None:
        shared = FieldMeta("service.name", "keyword")
        linker = linker_with_cache(
            {
                "payments-2026": [shared],
                "payments-2025": [shared],
            }
        )
        result = await linker.link("show errors", ["payments-*"], {})
        names = [f.name for f in result.relevant_fields]
        assert names.count("service.name") == 1


class TestCacheStatus:

    def test_empty_cache_reports_stale(self) -> None:
        linker = SchemaLinker()
        status = linker.cache_status()
        assert status["index_count"] == 0
        assert status["is_stale"] is True
        assert status["last_refreshed"] is None

    def test_index_and_field_counts_are_accurate(self) -> None:
        linker = linker_with_cache(
            {
                "payments-2026": [
                    FieldMeta("service.name", "keyword"),
                    FieldMeta("log.level", "keyword"),
                ],
                "auth-2026": [
                    FieldMeta("user.id", "keyword"),
                ],
            }
        )
        status = linker.cache_status()
        assert status["index_count"] == 2
        assert status["field_count"] == 3

    def test_fresh_refresh_reports_not_stale(self) -> None:
        from datetime import datetime, timezone

        linker = linker_with_cache(
            {"payments-2026": [FieldMeta("service.name", "keyword")]}
        )
        linker._last_refreshed = datetime.now(timezone.utc)

        status = linker.cache_status()

        assert status["is_stale"] is False
        assert status["last_refreshed"] is not None
        assert status["index_count"] == 1
