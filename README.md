# NexGen

Ask a question about an incident, such as “Why is checkout returning 502s?” NexGen searches recent logs and runbooks, scores anomalies, and returns a root-cause report with supporting evidence.

## Project architecture

Master coordinates each investigation. Query returns log evidence from Elasticsearch, and RAG returns relevant passages from Qdrant. Master's telemetry subsystem indexes incoming logs, scores the hits selected for an investigation, and supplies early warnings to the console.

```mermaid
flowchart TB
    user["Investigator"] --> console
    subgraph master["Master"]
        console["Web console and API · 8000"] --> orchestrator["Investigation orchestrator"]
        orchestrator -->|Score log hits| telemetry["Telemetry subsystem · 8003"]
        telemetry -->|Alerts and timeline| console
    end
    logs["Application logs"] --> telemetry
    telemetry -->|Index events| es[(Elasticsearch)]
    orchestrator -->|Retrieve logs| query["Query · 8001"]
    query -->|Search| es
    orchestrator -->|Retrieve runbooks| rag["RAG · 8002"]
    rag -->|Index and search documents| qdrant[(Qdrant)]
    orchestrator <-->|Session state| redis[(Redis)]
```

Follow an investigation through the [Master architecture, including telemetry](master/README.md#architecture), the [Query pipeline](query/README.md#architecture), and the [RAG indexing and retrieval pipeline](rag/README.md#architecture).

## Run a local investigation

From the repository root, start the stack with Docker Compose on a trusted development machine. The default configuration uses Ollama locally and requires no API key. The first run downloads models.

```bash
docker compose up --build -d
docker compose logs -f ollama-pull
```

Once the model downloads finish, check the services and load a sample incident. The seed script requires Python 3.12 and prints a question based on the logs it ingested.

```bash
curl -fsS http://localhost:8000/dashboard/status
python3 scripts/seed_demo.py --scenario db-04
```

Open the [web console](http://localhost:8000/) and enter the printed question. Use `docker compose down` to stop the stack and retain the data volumes.

## Model configuration

To use a hosted model, copy the root `.env.example` to `.env`, set `LLM_BASE_URL`, `LLM_MODEL`, and `LLM_API_KEY`, then rerun `docker compose up -d`. Embeddings still use local Ollama. See the [configuration example](.env.example) and [security policy](SECURITY.md) before using incident data.

## Development

Use Python 3.12 and uv for service-level work. For example, run `cd master && uv run pytest` to test the orchestrator. The [contributor guide](AGENTS.md) covers the other services and end-to-end tests. Contributors should follow the [code of conduct](CODE_OF_CONDUCT.md). NexGen is distributed under the [MIT License](LICENSE).
