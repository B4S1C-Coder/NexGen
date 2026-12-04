# NexGen Master Orchestrator

Takes a plain-English question about an incident, fetches logs (Query service) and docs (RAG service) in parallel,
scores the logs for anomalies (Telemetry service), finds and verifies the root cause, and returns an `RCAReport`.
It also serves the web console (chat + service map + error timeline + early warnings) at `/`. See [STUDY_GUIDE.md](../STUDY_GUIDE.md) for the
design and [eval/RESULTS.md](eval/RESULTS.md) for benchmark numbers.

```mermaid
flowchart LR
    Q([Question]) --> I[intent] --> P[planner] --> E[executor]
    E -->|parallel| L[(Query /retrieve)]
    E -->|parallel| D[(RAG /knowledge)]
    L --> A[(Telemetry /detect)]
    A --> C[context]
    L --> C
    D --> C
    C --> R[reasoner] --> V[validator] --> S[synthesiser] --> O([RCAReport])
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
