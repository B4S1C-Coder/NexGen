# NexGen Query Service (NL → KQL, port 8001)

Query turns a natural-language log request from Master into Kibana Query Language (KQL), searches Elasticsearch, and returns masked log hits in a `LogRetrievalResult`.

## Architecture

```mermaid
flowchart TD
    req["Master calls POST /retrieve"] --> schema["Select relevant indices and fields"]
    schema --> examples["Select similar query examples"]
    examples --> gen["Generate KQL using a model or rules"]
    gen --> valid{"Valid for this schema?"}
    valid -->|Retry with validation feedback| gen
    valid -->|Attempts exhausted| error["Return retrieval error"]
    valid -->|Yes| dsl["Translate KQL to Elasticsearch DSL"]
    dsl --> search["Search Elasticsearch"]
    search --> mask["Mask personal data in log hits"] --> result["Return LogRetrievalResult to Master"]
```

## Run

```bash
cd query
uv sync --extra dev
GROQ_API_KEY=... GROQ_MODEL=openai/gpt-oss-20b uv run uvicorn src.main:app --port 8001
GROQ_BASE_URL=http://localhost:11434/v1 GROQ_MODEL=llama3.2 uv run uvicorn src.main:app --port 8001  # local
uv run uvicorn src.main:app --port 8001   # no LLM: deterministic rule-based KQL
uv run pytest            # unit tests; Elasticsearch/LLM tests skip if those are not running
```

Endpoints: `POST /retrieve`, `GET /health`, `GET /schema-cache/status`, `GET /metrics` (Prometheus).
