from __future__ import annotations

from collections import Counter, defaultdict
from dataclasses import dataclass
import numpy as np

from nexgen_shared.schemas import AnomalyReport, LogHit, ServiceAnomaly

from .drain import Drain
from .parsers import SEVERITY

LEVEL_WEIGHT = {0: 0.0, 1: 0.0, 2: 0.6, 3: 0.85, 4: 1.0}
LINE_THRESHOLD = 0.6
WARM_STORE = 1000


def severity(level: str | None) -> int:
    level = (level or "INFO").upper()
    level = {"WARNING": "WARN", "CRITICAL": "FATAL", "ERR": "ERROR"}.get(level, level)
    return SEVERITY.get(level, 1)


def line_score(rarity: float, level: int) -> float:
    return round(0.5 * rarity + 0.5 * LEVEL_WEIGHT[level], 4)


@dataclass
class ScoredLine:
    hit: LogHit
    template: str
    score: float
    novel: bool


class LiveDetector:

    def __init__(self, store: Drain) -> None:
        self.store = store

    def score_lines(self, hits: list[LogHit]) -> list[ScoredLine]:
        warm = self.store.total >= WARM_STORE
        local = Drain()
        if not warm:
            for hit in hits:
                local.add(hit.message or "")
        out = []
        for hit in hits:
            message = hit.message or ""
            cluster = self.store.match(message) if warm else local.match(message)
            novel = cluster is None
            rarity = 1.0 if novel else (self.store if warm else local).rarity(cluster)
            template = cluster.template if cluster else message
            out.append(ScoredLine(hit, template, line_score(rarity, severity(hit.level)), novel and warm))
        return out

    def report(self, query_id: str, hits: list[LogHit]) -> AnomalyReport:
        by_service: dict[str, list[ScoredLine]] = defaultdict(list)
        for line in self.score_lines(hits):
            by_service[line.hit.service or "unknown"].append(line)
        services = []
        for service, lines in by_service.items():
            flagged = [l for l in lines if l.score >= LINE_THRESHOLD]
            top = max(l.score for l in lines)
            onsets = [l.hit.timestamp for l in flagged if l.hit.timestamp]
            ranked = sorted({l.template: l.score for l in flagged}.items(), key=lambda kv: -kv[1])
            services.append(ServiceAnomaly(
                service=service,
                score=round(min(1.0, 0.7 * top + 0.3 * len(flagged) / len(lines)), 3),
                anomalous_lines=len(flagged),
                total_lines=len(lines),
                onset=min(onsets) if onsets else None,
                top_templates=[t for t, _ in ranked[:3]],
            ))
        services.sort(key=lambda s: (-s.score, s.onset.timestamp() if s.onset else float("inf")))
        novel = sum(1 for l in by_service.values() for x in l if x.novel)
        return AnomalyReport(query_id=query_id, status="success", services=services, novel_templates=novel)


def count_matrix(sessions: list[list[int]], vocab: list[int] | None = None) -> tuple[np.ndarray, list[int]]:
    vocab = vocab or sorted({e for s in sessions for e in s})
    index = {e: i for i, e in enumerate(vocab)}
    X = np.zeros((len(sessions), len(vocab)), dtype=float)
    for row, session in enumerate(sessions):
        for event, n in Counter(session).items():
            if event in index:
                X[row, index[event]] = n
    return X, vocab


class TfIdf:
    def fit(self, X: np.ndarray) -> "TfIdf":
        df = (X > 0).sum(axis=0)
        self.idf = np.log((X.shape[0] + 1) / (df + 1)) + 1
        self.mean = (X * self.idf).mean(axis=0)
        return self

    def transform(self, X: np.ndarray) -> np.ndarray:
        return X * self.idf - self.mean


class PCADetector:

    def __init__(self, variance: float = 0.95, alpha: float = 3.2905) -> None:
        self.variance = variance
        self.alpha = alpha

    def fit(self, X: np.ndarray) -> "PCADetector":
        cov = np.cov(X, rowvar=False)
        values, vectors = np.linalg.eigh(cov)
        order = np.argsort(values)[::-1]
        values, vectors = np.clip(values[order], 0, None), vectors[:, order]
        k = int(np.searchsorted(np.cumsum(values) / max(values.sum(), 1e-12), self.variance) + 1)
        P = vectors[:, :k]
        self.C = np.eye(X.shape[1]) - P @ P.T
        rest = values[k:]
        phi = [float(np.sum(rest ** i)) for i in (1, 2, 3)]
        if phi[0] <= 0:
            self.threshold = 1e-9
            return self
        h0 = 1.0 - 2 * phi[0] * phi[2] / (3 * phi[1] ** 2)
        self.threshold = phi[0] * (
            self.alpha * np.sqrt(2 * phi[1] * h0 ** 2) / phi[0] + 1 + phi[1] * h0 * (h0 - 1) / phi[0] ** 2
        ) ** (1 / h0)
        return self

    def spe(self, X: np.ndarray) -> np.ndarray:
        residual = X @ self.C
        return np.sum(residual ** 2, axis=1)

    def predict(self, X: np.ndarray) -> np.ndarray:
        return (self.spe(X) > self.threshold).astype(int)


def prf(y_true: np.ndarray, y_pred: np.ndarray) -> dict[str, float]:
    tp = int(np.sum((y_pred == 1) & (y_true == 1)))
    fp = int(np.sum((y_pred == 1) & (y_true == 0)))
    fn = int(np.sum((y_pred == 0) & (y_true == 1)))
    p = tp / (tp + fp) if tp + fp else 0.0
    r = tp / (tp + fn) if tp + fn else 0.0
    f = 2 * p * r / (p + r) if p + r else 0.0
    return {"precision": round(p, 3), "recall": round(r, 3), "f1": round(f, 3), "tp": tp, "fp": fp, "fn": fn}
