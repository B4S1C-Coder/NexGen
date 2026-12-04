from __future__ import annotations

import json
from pathlib import Path


class Topology:

    def __init__(self, graph: dict[str, dict[str, list[str]]]) -> None:
        self.graph = graph

    @classmethod
    def load(cls, path: Path) -> Topology:
        return cls(json.loads(path.read_text()) if path.exists() else {})

    @property
    def services(self) -> list[str]:
        names = set(self.graph)
        for node in self.graph.values():
            names.update(node.get("dependencies", []))
        return sorted(names)

    def dependencies(self, service: str) -> list[str]:
        return self.graph.get(service, {}).get("dependencies", [])

    def reachable(self, start: str) -> list[str]:
        seen: list[str] = []
        stack = list(self.dependencies(start))
        while stack:
            current = stack.pop(0)
            if current not in seen and current != start:
                seen.append(current)
                stack.extend(self.dependencies(current))
        return seen

    def can_reach(self, start: str, target: str) -> bool:
        return start == target or target in self.reachable(start)

    def caller_counts(self) -> dict[str, int]:
        return {s: sum(1 for other in self.services if other != s and s in self.reachable(other)) for s in self.services}
