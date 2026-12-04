from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from src.llm import ask_json, models_of, parse_json


def reply(text: str) -> SimpleNamespace:
    return SimpleNamespace(choices=[SimpleNamespace(message=SimpleNamespace(content=text))])


def test_models_of_splits_fallbacks():
    assert models_of("a:free, b:free,") == ["a:free", "b:free"]


def test_parse_json_handles_fences_and_prose():
    assert parse_json('```json\n{"a": 1}\n```') == {"a": 1}
    assert parse_json('Sure! Here it is: {"ranking": ["x"]} hope that helps') == {"ranking": ["x"]}
    with pytest.raises(ValueError):
        parse_json("[1, 2]")


async def test_ask_json_falls_back_to_next_model():
    client = SimpleNamespace(chat=SimpleNamespace(completions=SimpleNamespace(
        create=AsyncMock(side_effect=[RuntimeError("429 upstream"), reply('{"ok": true}')])
    )))
    assert await ask_json(client, "primary,backup", "sys", "user") == {"ok": True}
    assert [c.kwargs["model"] for c in client.chat.completions.create.call_args_list] == ["primary", "backup"]


async def test_ask_json_raises_when_all_models_fail():
    client = SimpleNamespace(chat=SimpleNamespace(completions=SimpleNamespace(
        create=AsyncMock(side_effect=RuntimeError("down")))))
    with pytest.raises(RuntimeError):
        await ask_json(client, "a,b", "sys", "user")
