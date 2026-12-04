from __future__ import annotations

import json
import logging
import re
from dataclasses import dataclass
from pathlib import Path

logger = logging.getLogger(__name__)

EXAMPLES_PATH = Path(__file__).parent.parent / "data" / "few_shot_examples.jsonl"
TOP_K = 4


@dataclass
class FewShotExample:

    nl: str
    kql: str
    score: float | None = None


class FewShotSelector:

    def __init__(self, path: Path = EXAMPLES_PATH, top_k: int = TOP_K) -> None:
        self._path = path
        self._top_k = top_k
        self._examples: list[FewShotExample] = []

    async def startup(self) -> None:
        self._examples = _load_examples(self._path)
        logger.info("FewShotSelector loaded %d examples.", len(self._examples))

    async def shutdown(self) -> None:
        pass

    async def select(self, natural_language: str) -> list[FewShotExample]:
        words = _words(natural_language)
        scored = [
            FewShotExample(nl=ex.nl, kql=ex.kql, score=float(len(words & _words(ex.nl))))
            for ex in self._examples
        ]
        scored.sort(key=lambda ex: ex.score or 0.0, reverse=True)
        return scored[: self._top_k]


def _words(text: str) -> set[str]:
    return {w for w in re.findall(r"[a-z0-9_.-]+", text.lower()) if len(w) >= 3}


def _load_examples(path: Path) -> list[FewShotExample]:
    if not path.exists():
        logger.warning("Few-shot examples file not found: %s", path)
        return []
    examples = []
    for line in path.read_text(encoding="utf-8").splitlines():
        try:
            obj = json.loads(line)
            examples.append(FewShotExample(nl=obj["nl"], kql=obj["kql"]))
        except (json.JSONDecodeError, KeyError):
            continue
    return examples
