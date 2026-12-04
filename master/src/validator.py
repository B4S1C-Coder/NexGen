from __future__ import annotations

from pydantic import BaseModel

from nexgen_shared.errors import E008TopologyVerificationRejected
from nexgen_shared.schemas import RCASynthesisInput

from src.reasoner import Hypothesis, is_problem
from src.topology import Topology


class Verdict(BaseModel):

    accepted: bool
    reason: str


class ValidatorAgent:

    def __init__(self, topology: Topology) -> None:
        self.topology = topology

    def validate(self, hypothesis: Hypothesis, context: RCASynthesisInput) -> Verdict:
        culprit, symptom = hypothesis.culprit_service, hypothesis.symptom_service

        if symptom in self.topology.graph and not self.topology.can_reach(symptom, culprit):
            error = E008TopologyVerificationRejected(f"{symptom} does not depend on {culprit}")
            return Verdict(accepted=False, reason=str(error))

        symptom_times = [
            h.timestamp for h in context.log_evidence if h.service == symptom and is_problem(h) and h.timestamp
        ]
        if symptom_times and hypothesis.first_seen and hypothesis.first_seen > min(symptom_times):
            return Verdict(accepted=False, reason=f"{culprit} first failed after {symptom} did")

        mentioned = any(
            culprit == h.service or culprit in (h.message or "").lower() for h in context.log_evidence
        ) or any(culprit in c.content.lower() for c in context.knowledge_context)
        if not mentioned:
            return Verdict(accepted=False, reason=f"no log line or doc mentions {culprit}")

        return Verdict(accepted=True, reason="topology, timing and grounding checks passed")
