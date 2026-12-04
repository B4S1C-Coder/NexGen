from __future__ import annotations

import json
import math
import re
import threading
from dataclasses import dataclass, field
from pathlib import Path

WILDCARD = "<*>"
_WORD = re.compile(r"^[A-Za-z][a-z]+[.:,;!]?$")

MASKS = [
    (re.compile(r"blk_-?\d+"), "<BLK>"),
    (re.compile(r"\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b", re.I), "<UUID>"),
    (re.compile(r"(/|)(\d{1,3}\.){3}\d{1,3}(:\d+)?\b"), "<IP>"),
    (re.compile(r"\b0x[0-9a-f]+\b", re.I), "<HEX>"),
    (re.compile(r"\b[0-9a-f]{16,}\b", re.I), "<HEX>"),
    (re.compile(r"(?<![A-Za-z])-?\d+(\.\d+)?(ms|s|m|h|kb|mb|gb|%)?(?![A-Za-z])", re.I), "<NUM>"),
]


def mask(content: str) -> str:
    for pattern, token in MASKS:
        content = pattern.sub(token, content)
    return content


def _is_param(token: str) -> bool:
    return token == WILDCARD or (token.startswith("<") and token.endswith(">"))


def _is_word(token: str) -> bool:
    return bool(_WORD.match(token))


def _has_digit(token: str) -> bool:
    return any(ch.isdigit() for ch in token)


@dataclass
class Cluster:
    cluster_id: int
    tokens: list[str]
    size: int = 0
    max_level: int = 0

    @property
    def template(self) -> str:
        return " ".join(self.tokens)


@dataclass
class _Node:
    children: dict[str, "_Node"] = field(default_factory=dict)
    clusters: list[int] = field(default_factory=list)


class Drain:
    def __init__(self, depth: int = 4, sim_threshold: float = 0.5, max_children: int = 100,
                 word_threshold: float = 0.8) -> None:
        self.depth = max(3, depth)
        self.sim_threshold = sim_threshold
        self.word_threshold = word_threshold
        self.max_children = max_children
        self.clusters: dict[int, Cluster] = {}
        self.root = _Node()
        self.total = 0
        self._lock = threading.Lock()

    def add(self, content: str, severity: int = 0) -> tuple[Cluster, bool]:
        tokens = mask(content).split()
        with self._lock:
            self.total += 1
            match = self._search(tokens)
            created = match is None
            if match is None:
                match = Cluster(cluster_id=len(self.clusters) + 1, tokens=tokens)
                self.clusters[match.cluster_id] = match
                self._insert(match)
            else:
                match.tokens = [a if a == b else WILDCARD for a, b in zip(match.tokens, tokens)]
            match.size += 1
            match.max_level = max(match.max_level, severity)
            return match, created

    def match(self, content: str) -> Cluster | None:
        with self._lock:
            return self._search(mask(content).split())

    def _path(self, tokens: list[str]) -> list[str]:
        keys = [str(len(tokens))]
        for token in tokens[: self.depth - 2]:
            keys.append(WILDCARD if _has_digit(token) or token.startswith("<") else token)
        return keys

    def _search(self, tokens: list[str]) -> Cluster | None:
        node = self.root
        for key in self._path(tokens):
            nxt = node.children.get(key) or node.children.get(WILDCARD)
            if nxt is None:
                return None
            node = nxt
        best, best_sim, best_params = None, -1.0, 0
        for cid in node.clusters:
            cluster = self.clusters[cid]
            same = sum(1 for a, b in zip(cluster.tokens, tokens) if a == b and not _is_param(a))
            params = sum(1 for a in cluster.tokens if _is_param(a))
            sim = same / max(1, len(tokens) - params)
            words_differ = any(a != b and _is_word(a) and _is_word(b) for a, b in zip(cluster.tokens, tokens))
            if words_differ and sim < self.word_threshold:
                continue
            if sim > best_sim or (sim == best_sim and best is not None and params > best_params):
                best, best_sim, best_params = cluster, sim, params
        return best if best is not None and best_sim >= self.sim_threshold else None

    def _insert(self, cluster: Cluster) -> None:
        node = self.root
        for i, key in enumerate(self._path(cluster.tokens)):
            if key not in node.children:
                if i > 0 and len(node.children) >= self.max_children:
                    key = WILDCARD
                node.children.setdefault(key, _Node())
            node = node.children[key]
        node.clusters.append(cluster.cluster_id)

    def rarity(self, cluster: Cluster) -> float:
        if self.total <= 1:
            return 1.0
        share = max(cluster.size, 1) / self.total
        common = max(c.size for c in self.clusters.values()) / self.total
        span = math.log(common * (self.total + 1))
        return max(0.0, min(1.0, math.log(common / share) / span)) if span > 0 else 0.0

    def to_dict(self) -> dict:
        return {
            "depth": self.depth, "sim_threshold": self.sim_threshold, "max_children": self.max_children,
            "total": self.total,
            "clusters": [[c.cluster_id, c.tokens, c.size, c.max_level] for c in self.clusters.values()],
        }

    @classmethod
    def from_dict(cls, data: dict) -> "Drain":
        drain = cls(data.get("depth", 4), data.get("sim_threshold", 0.5), data.get("max_children", 100))
        drain.total = data.get("total", 0)
        for cid, tokens, size, level in data.get("clusters", []):
            cluster = Cluster(cid, tokens, size, level)
            drain.clusters[cid] = cluster
            drain._insert(cluster)
        return drain

    def save(self, path: Path) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        with self._lock:
            payload = json.dumps(self.to_dict())
        tmp = path.with_suffix(".tmp")
        tmp.write_text(payload)
        tmp.replace(path)

    @classmethod
    def load(cls, path: Path, **kwargs) -> "Drain":
        return cls.from_dict(json.loads(path.read_text())) if path.exists() else cls(**kwargs)
