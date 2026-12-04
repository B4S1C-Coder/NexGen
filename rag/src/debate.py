from __future__ import annotations

import re
from pathlib import Path

import httpx

from nexgen_shared.errors import E007KnowledgeConflictUnresolved

from .conflict import ConflictPair
from .preprocessor import ChunkMetadata, RankedChunk
from .settings import Settings

_PROMPTS_DIR = Path(__file__).resolve().parent.parent / "prompts"


class MultiAgentDebate:

    def __init__(self, settings: Settings) -> None:
        self._ollama_base_url = settings.ollama_base_url.rstrip("/")
        base = self._ollama_base_url
        self._chat_url = f"{base}/chat/completions" if base.endswith("/v1") else f"{base}/v1/chat/completions"
        self._model = settings.debate_llm_model
        self._max_tokens = settings.debate_llm_max_tokens
        self._headers = (
            {"Authorization": f"Bearer {settings.debate_llm_api_key}"} if settings.debate_llm_api_key else {}
        )
        self._max_rounds = settings.max_debate_rounds
        self._agent_prompt_template = self._load_prompt("debate_agent.txt")
        self._aggregator_prompt_template = self._load_prompt("debate_aggregator.txt")

    @staticmethod
    def _load_prompt(filename: str) -> str:
        path = _PROMPTS_DIR / filename
        return path.read_text(encoding="utf-8")

    async def _call_llm(self, prompt: str, client: httpx.AsyncClient) -> str:
        last: Exception = RuntimeError("no debate model configured")
        for model in [m.strip() for m in self._model.split(",") if m.strip()]:
            try:
                response = await client.post(
                    self._chat_url,
                    headers=self._headers,
                    json={
                        "model": model,
                        "messages": [{"role": "user", "content": prompt}],
                        "temperature": 0.3,
                        "max_tokens": self._max_tokens,
                    },
                    timeout=45.0,
                )
                response.raise_for_status()
                content = response.json()["choices"][0]["message"]["content"]
                if content:
                    return content
                last = RuntimeError(f"{model} returned an empty reply")
            except (httpx.HTTPError, KeyError, IndexError, ValueError) as exc:
                last = exc
        raise last

    def _build_agent_prompt(self, chunk_content: str, opposing_content: str) -> str:
        return self._agent_prompt_template.format(
            chunk_content=chunk_content,
            opposing_chunk_content=opposing_content,
        )

    def _build_aggregator_prompt(
        self,
        agent1_argument: str,
        agent2_argument: str,
        conflict: ConflictPair,
    ) -> str:
        return self._aggregator_prompt_template.format(
            agent1_argument=agent1_argument,
            agent2_argument=agent2_argument,
            chunk_i_tier=conflict.chunk_i.metadata.authority_tier,
            chunk_i_created_at=str(conflict.chunk_i.metadata.created_at),
            chunk_j_tier=conflict.chunk_j.metadata.authority_tier,
            chunk_j_created_at=str(conflict.chunk_j.metadata.created_at),
        )

    @staticmethod
    def parse_winner(aggregator_output: str) -> tuple[str, str | None]:
        winner_match = re.search(
            r"WINNER:\s*(1|2|MERGE)", aggregator_output, re.IGNORECASE
        )
        if not winner_match:
            return "", None

        winner = winner_match.group(1).upper()

        merged_summary: str | None = None
        if winner == "MERGE":
            merge_match = re.search(
                r"MERGED_SUMMARY:\s*(.+)", aggregator_output, re.DOTALL
            )
            if merge_match:
                merged_summary = merge_match.group(1).strip()
                words = merged_summary.split()
                if len(words) > 200:
                    merged_summary = " ".join(words[:200])

        return winner, merged_summary

    async def resolve(self, conflict: ConflictPair) -> RankedChunk:
        async with httpx.AsyncClient() as client:
            for _round in range(self._max_rounds):
                agent1_prompt = self._build_agent_prompt(
                    conflict.chunk_i.content, conflict.chunk_j.content
                )
                agent1_argument = await self._call_llm(agent1_prompt, client)

                agent2_prompt = self._build_agent_prompt(
                    conflict.chunk_j.content, conflict.chunk_i.content
                )
                agent2_argument = await self._call_llm(agent2_prompt, client)

                agg_prompt = self._build_aggregator_prompt(
                    agent1_argument, agent2_argument, conflict
                )
                aggregator_output = await self._call_llm(agg_prompt, client)

                winner, merged_summary = self.parse_winner(aggregator_output)

                if winner == "1":
                    return conflict.chunk_i
                elif winner == "2":
                    return conflict.chunk_j
                elif winner == "MERGE" and merged_summary:
                    return RankedChunk(
                        chunk_id=f"{conflict.chunk_i.chunk_id}-merged",
                        content=merged_summary,
                        metadata=ChunkMetadata(
                            chunk_id=f"{conflict.chunk_i.chunk_id}-merged",
                            doc_id=conflict.chunk_i.metadata.doc_id,
                            source_type=conflict.chunk_i.metadata.source_type,
                            source_uri=conflict.chunk_i.metadata.source_uri,
                            authority_tier=conflict.chunk_i.metadata.authority_tier,
                            created_at=conflict.chunk_i.metadata.created_at,
                            resolution_status="resolved",
                            is_accepted_answer=False,
                            recency_score=max(
                                conflict.chunk_i.metadata.recency_score,
                                conflict.chunk_j.metadata.recency_score,
                            ),
                        ),
                        score=max(conflict.chunk_i.score, conflict.chunk_j.score),
                    )

        raise E007KnowledgeConflictUnresolved(
            f"Conflict between chunks {conflict.chunk_i.chunk_id} and "
            f"{conflict.chunk_j.chunk_id} unresolved after {self._max_rounds} "
            f"debate rounds."
        )
