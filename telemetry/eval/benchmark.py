from __future__ import annotations

import csv
import re
import json
import sys
import time
import urllib.request
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
from sklearn.ensemble import IsolationForest
from sklearn.linear_model import LogisticRegression
from sklearn.model_selection import StratifiedKFold
from sklearn.tree import DecisionTreeClassifier

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from nexgen_shared.schemas import LogHit  # noqa: E402
from src.anomaly import LINE_THRESHOLD, LiveDetector, PCADetector, TfIdf, count_matrix, prf  # noqa: E402
from src.drain import Drain  # noqa: E402
from src.parsers import parse_lines  # noqa: E402

DATA = ROOT / "data" / "benchmarks"
SOURCES = {
    "HDFS_100k.log_structured.csv": "https://raw.githubusercontent.com/logpai/loglizer/master/data/HDFS/HDFS_100k.log_structured.csv",
    "anomaly_label.csv": "https://raw.githubusercontent.com/logpai/loglizer/master/data/HDFS/anomaly_label.csv",
    "BGL_2k.log": "https://raw.githubusercontent.com/logpai/loghub/master/BGL/BGL_2k.log",
}
SEEDS = [0, 1, 2, 3, 4]


def fetch() -> None:
    DATA.mkdir(parents=True, exist_ok=True)
    for name, url in SOURCES.items():
        if not (DATA / name).exists():
            print(f"downloading {name} ...")
            urllib.request.urlretrieve(url, DATA / name)


def grouping_accuracy(truth: list[str], predicted: list[int]) -> float:
    groups_t, groups_p = defaultdict(set), defaultdict(set)
    for i, (t, p) in enumerate(zip(truth, predicted)):
        groups_t[t].add(i)
        groups_p[p].add(i)
    correct = sum(len(members) for members in groups_p.values()
                  if groups_t[truth[next(iter(members))]] == members)
    return correct / len(truth)


def models() -> dict:
    return {
        "PCA (unsupervised)": lambda: PCADetector(),
        "IsolationForest (unsupervised)": lambda: IsolationForest(n_estimators=200, contamination=0.03, random_state=0),
        "LogisticRegression (supervised)": lambda: LogisticRegression(max_iter=2000, class_weight="balanced"),
        "DecisionTree (supervised)": lambda: DecisionTreeClassifier(class_weight="balanced", random_state=0),
    }


def evaluate_sessions(X: np.ndarray, y: np.ndarray, severity_flag: np.ndarray) -> dict:
    results: dict[str, list[dict]] = defaultdict(list)
    for seed in SEEDS:
        folds = StratifiedKFold(n_splits=2, shuffle=True, random_state=seed)
        train, test = next(folds.split(X, y))
        scaler = TfIdf().fit(X[train])
        Xtr, Xte = scaler.transform(X[train]), scaler.transform(X[test])
        for name, make in models().items():
            model = make()
            if "supervised)" in name and "unsupervised" not in name:
                model.fit(Xtr, y[train])
                pred = model.predict(Xte)
            else:
                model.fit(Xtr)
                pred = model.predict(Xte)
                pred = (pred == -1).astype(int) if isinstance(model, IsolationForest) else pred
            results[name].append(prf(y[test], pred))
        results["Severity rule (any WARN+ line)"].append(prf(y[test], severity_flag[test]))
    summary = {}
    for name, runs in results.items():
        summary[name] = {k: round(float(np.mean([r[k] for r in runs])), 3) for k in ("precision", "recall", "f1")}
    return summary


def hdfs() -> dict:
    started = time.perf_counter()
    with open(DATA / "HDFS_100k.log_structured.csv", newline="") as fh:
        rows = list(csv.DictReader(fh))
    raw = [f"{r['Date']} {r['Time']} {r['Pid']} {r['Level']} {r['Component']}: {r['Content']}" for r in rows]
    fmt, records = parse_lines(raw)
    drain = Drain(depth=4, sim_threshold=0.5)
    template_ids = [drain.add(r["message"])[0].cluster_id for r in records]
    accuracy = grouping_accuracy([r["EventId"] for r in rows], template_ids)

    labels = {}
    with open(DATA / "anomaly_label.csv", newline="") as fh:
        for row in csv.DictReader(fh):
            labels[row["BlockId"]] = int(row["Label"] == "Anomaly")
    sessions: dict[str, list[int]] = defaultdict(list)
    warn: dict[str, int] = defaultdict(int)
    for record, tid in zip(records, template_ids):
        for block in set(re.findall(r"blk_-?\d+", record["message"])):
            sessions[block].append(tid)
            warn[block] |= record["log.level"] in ("WARN", "ERROR", "FATAL")
    blocks = [b for b in sessions if b in labels]
    truth_sessions: dict[str, list[str]] = defaultdict(list)
    for row in rows:
        for block in set(re.findall(r"blk_-?\d+", row["Content"])):
            truth_sessions[block].append(row["EventId"])
    vectors = {b: tuple(sorted(Counter(truth_sessions[b]).items())) for b in blocks}
    normal = {vectors[b] for b in blocks if not labels[b]}
    hidden = sum(1 for b in blocks if labels[b] and vectors[b] in normal)
    X, _ = count_matrix([sessions[b] for b in blocks])
    y = np.array([labels[b] for b in blocks])
    flag = np.array([warn[b] for b in blocks])
    return {
        "lines": len(rows), "format_detected": fmt, "templates_found": len(drain.clusters),
        "templates_truth": len({r["EventId"] for r in rows}), "parsing_grouping_accuracy": round(accuracy, 3),
        "sessions": len(blocks), "anomalous_sessions": int(y.sum()),
        "anomalous_sessions_identical_to_a_normal_one": hidden,
        "note": "the 100k slice cuts most failures off, so these sessions cannot be told apart by any count model",
        "session_detection (mean of 5 random 50/50 splits)": evaluate_sessions(X, y, flag),
        "seconds": round(time.perf_counter() - started, 1),
    }


def bgl(window: int = 20, step: int = 10) -> dict:
    lines = (DATA / "BGL_2k.log").read_text(errors="replace").splitlines()
    fmt, records = parse_lines(lines)
    y_line = np.array([int(bool(r.get("label.anomaly"))) for r in records])
    drain = Drain(depth=4, sim_threshold=0.5)
    tids = [drain.add(r["message"])[0].cluster_id for r in records]
    starts = range(0, len(records) - window + 1, step)
    X, _ = count_matrix([tids[s:s + window] for s in starts])
    y = np.array([int(y_line[s:s + window].any()) for s in starts])
    flag = np.array([int(any(r["log.level"] in ("ERROR", "FATAL") for r in records[s:s + window])) for s in starts])

    hits = [LogHit(timestamp=datetime.fromisoformat(r["@timestamp"]), service=r["service.name"],
                   level=r["log.level"], message=r["message"]) for r in records]
    scored = LiveDetector(Drain()).score_lines(hits)
    live = prf(y_line, np.array([int(s.score >= LINE_THRESHOLD) for s in scored]))
    return {
        "lines": len(records), "format_detected": fmt, "anomalous_lines": int(y_line.sum()),
        "templates_found": len(drain.clusters), "windows": len(y), "anomalous_windows": int(y.sum()),
        f"window_detection ({window}-line windows, step {step}; mean of 5 splits)": evaluate_sessions(X, y, flag),
        "live_line_detector (no training, rarity + severity)": live,
    }


def main() -> None:
    fetch()
    results = {"generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"), "HDFS": hdfs(), "BGL": bgl()}
    (ROOT / "eval" / "results.json").write_text(json.dumps(results, indent=2) + "\n")
    print(json.dumps(results, indent=2))


if __name__ == "__main__":
    main()
