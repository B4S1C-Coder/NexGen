# NexGen Master Orchestrator

Master serves the web console at `/` and turns an incident question into an `RCAReport` backed by logs and runbooks. Its telemetry subsystem handles log ingestion, anomaly scoring, and early warnings. See the [evaluation results](eval/RESULTS.md) for benchmark numbers.

## Architecture

The planner can request logs and runbooks in parallel. Anomaly scoring depends on the retrieved log hits. The reasoner combines the available evidence, and the validator checks the proposed cause before Master builds the report.

```mermaid
flowchart TD
    question["Question and session context"] --> intent["Classify intent and plan tasks"]
    intent --> executor["Execute task graph"]
    executor --> query["Query /retrieve"]
    executor --> rag["RAG /knowledge"]
    query -->|Log hits| context["Assemble incident context"]
    query -->|Log hits| detect["Master telemetry /detect"]
    detect -->|Anomaly scores| context
    rag -->|Runbook passages| context
    context --> reason["Rank candidate causes"] --> validate["Validate hypothesis"] --> report["Synthesize RCAReport"]
```

### Telemetry within Master

Compose runs the [telemetry code](../telemetry/src/) in a worker on port 8003. Master forwards console uploads to it and reads alerts and timelines for the dashboard. The background watcher can raise an alert before anyone opens an investigation.

```mermaid
flowchart LR
    uploads["Console uploads or incoming logs"] --> ingest["Parse events and assign log templates"]
    ingest --> es[(Elasticsearch)]
    es -->|Recent errors and counts| watch["Scan for unusual patterns and trends"]
    watch --> alerts["Early warnings"]
    alerts --> dashboard["Master dashboard"]
    es -->|Error timeline| dashboard
    alerts -->|Optional| webhook["Alert webhook"]
```

## Run

```bash
cd master
uv sync
cp .env.example .env            # MOCK_SERVICES=true works with nothing else running
uv run uvicorn src.main:app --port 8000   # then open http://localhost:8000
uv run pytest                   # tests
uv run python eval/run_eval.py --mode rules   # benchmark without LLM
uv run python eval/run_eval.py --mode llm     # benchmark with the LLM in .env
```

## Endpoints

```bash
curl localhost:8000/health
curl -X POST localhost:8000/query -H 'Content-Type: application/json' -d '{
  "query_id": "1", "session_id": "demo", "timestamp_utc": "2026-10-03T10:00:00Z",
  "raw_text": "Why are users getting 504 timeouts when logging in through the gateway?"}'
curl localhost:8000/session/demo      # 404 if the session does not exist
curl -N -X POST localhost:8000/query/stream -H 'Content-Type: application/json' \
  -d '{"question": "Why is checkout returning 502s?", "session_id": "demo"}'   # Server-Sent Events per stage
curl localhost:8000/incidents          # recent analyses
curl localhost:8000/dashboard/status   # health of every service
```

A follow-up that names no service ("and since when?") reuses the services of the previous question in the session.
"Last 2 hours" / "today" in a question sets the log time window (default `LOG_LOOKBACK`).
