# NexGen RAG Service (port 8002)

RAG indexes runbooks, incident reports, and chat threads, then returns passages relevant to an investigation as a `KnowledgeResult`. See the [evaluation results](tests/eval/RESULTS.md) for retrieval metrics.

## Architecture

Ingestion and retrieval share a Qdrant collection. At query time, dense search finds semantically similar passages while sparse search matches terms such as service names and error codes.

```mermaid
flowchart TD
    docs["Local documents, Jira, or Slack"] --> ingest["Load, chunk, and tag documents"]
    ingest --> store[("Qdrant collection")]
    req["Master calls POST /knowledge"] --> dense["Dense vector search"]
    req --> sparse["Sparse keyword search"]
    store --> dense
    store --> sparse
    dense --> fusion["Fuse ranked results"]
    sparse --> fusion
    fusion --> rank["Re-rank and score source authority"]
    rank --> conflicts{"Conflicting passages?"}
    conflicts -->|Yes| debate["Resolve competing evidence"]
    debate --> compress["Compress and restore technical identifiers"]
    conflicts -->|No| compress
    compress --> result["Return KnowledgeResult to Master"]
```

## Run

```bash
cd rag
uv sync
LLAMACPP_EMBED_SERVER_URL=http://localhost:11434 uv run uvicorn src.main:app --port 8002   # needs Qdrant + Ollama
uv run pytest            # unit + integration tests (mocked); the live eval is opt-in
AUTO_INGEST=true ...     # index data/docs on startup (used by docker compose)
scripts/eval.sh          # RAGAS-style evaluation -> tests/eval/RESULTS.md
```

Jira and Slack connectors register automatically when `JIRA_BASE_URL` + `JIRA_API_TOKEN` or `SLACK_BOT_TOKEN`
are set; ingest them with `{"source_type": "jira"}` / `{"source_type": "slack"}`. If a model cannot be
downloaded, re-ranking falls back to lexical overlap and the conflict check is skipped; if one retriever
fails the other is still used and the result is marked `partial`.
