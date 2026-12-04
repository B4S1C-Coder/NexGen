from __future__ import annotations

import json
from typing import Any

from openai import AsyncOpenAI

from src.settings import MASTER_DIR


def load_prompt(name: str) -> str:
    return (MASTER_DIR / "src" / "prompts" / f"{name}.txt").read_text()


def models_of(model: str) -> list[str]:
    return [m.strip() for m in model.split(",") if m.strip()]


def parse_json(raw: str) -> dict[str, Any]:
    raw = raw.strip().removeprefix("```json").removeprefix("```").removesuffix("```").strip()
    try:
        data = json.loads(raw)
    except ValueError:
        start, end = raw.find("{"), raw.rfind("}")
        if start < 0 or end <= start:
            raise
        data = json.loads(raw[start : end + 1])
    if not isinstance(data, dict):
        raise ValueError("LLM reply is not a JSON object")
    return data


async def ask_json(client: AsyncOpenAI, model: str, system: str, user: str) -> dict[str, Any]:
    last: Exception = ValueError("no model configured")
    for name in models_of(model):
        try:
            response = await client.chat.completions.create(
                model=name,
                messages=[{"role": "system", "content": system}, {"role": "user", "content": user}],
                response_format={"type": "json_object"},
                temperature=0,
            )
            return parse_json(response.choices[0].message.content or "")
        except Exception as exc:
            last = exc
    raise last
