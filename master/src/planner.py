from __future__ import annotations

from typing import Any

from pydantic import BaseModel

from nexgen_shared.schemas import UserQuery

from src.intent import IntentResult
from src.topology import Topology


class ExecutionNode(BaseModel):

    step_id: str
    action_type: str
    dependencies: list[str] = []
    payload: dict[str, Any] = {}


class ExecutionGraph(BaseModel):

    query_id: str
    nodes: list[ExecutionNode]


class DAGPlanner:

    def __init__(self, anomalies: bool = True, default_window: str = "now-1h") -> None:
        self.anomalies = anomalies
        self.default_window = default_window

    def plan(self, query: UserQuery, intent: IntentResult, topology: Topology) -> ExecutionGraph:
        hints = list(intent.index_hints)
        for hint in intent.index_hints:
            for dep in topology.reachable(hint.removesuffix("-*")):
                if f"{dep}-*" not in hints:
                    hints.append(f"{dep}-*")
        log_question = query.raw_text if intent.is_quantitative else "All log events with level WARN or ERROR"

        nodes: list[ExecutionNode] = []
        if intent.logs_needed:
            nodes.append(ExecutionNode(
                step_id="fetch_logs", action_type="FETCH_LOGS",
                payload={"index_hints": hints, "natural_language": log_question,
                         "time_from": intent.time_from or self.default_window},
            ))
            if self.anomalies and not intent.is_quantitative:
                nodes.append(ExecutionNode(step_id="detect_anomalies", action_type="DETECT_ANOMALIES",
                                           dependencies=["fetch_logs"]))
        if intent.docs_needed:
            nodes.append(ExecutionNode(step_id="fetch_docs", action_type="FETCH_DOCS"))
        nodes.append(ExecutionNode(
            step_id="synthesize", action_type="SYNTHESIZE",
            dependencies=[n.step_id for n in nodes], payload={"original_query": query.raw_text},
        ))
        return ExecutionGraph(query_id=query.query_id, nodes=nodes)
