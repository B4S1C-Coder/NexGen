# Repository Guidelines

## Project structure

NexGen has four Python services. `master/` orchestrates requests and serves the interface in `master/ui/`. `query/` translates natural-language questions into log queries. `rag/` retrieves supporting documents, and `telemetry/` ingests logs and detects anomalies. Each service keeps application code in `src/`, tests in `tests/`, and dependencies in its own `pyproject.toml`.

Edit shared request and response models in `nexgen_shared/nexgen_shared/schemas.py`. Query and RAG prompts live in their respective `prompts/` directories. RAG reference documents live in `rag/data/docs/`. Make service changes in the top-level directories. The `legacy/` tree contains historical code.

## Build and run locally

Use Python 3.12 and uv. Run Compose commands from the repository root and uv commands from the service directory you are changing.

- `docker compose up --build -d` builds and starts the stack. The master API listens on port 8000.
- `docker compose logs -f query` follows the query service logs.
- `uv sync` installs a service’s dependencies. In `query/`, use `uv sync --extra dev` to include development tools.
- `uv run uvicorn src.main:app --reload --port 8001` runs the query API locally from `query/`.

## Coding style

Use four-space indentation, snake_case for Python modules and functions, and PascalCase for classes. In `query/`, use `uv run ruff check src tests` for linting and `uv run mypy src` for strict type checking. Its Ruff configuration sets an 88-character line length.

## Testing

Use pytest and pytest-asyncio. Name test files `test_<behavior>.py` and test functions `test_<expected_outcome>`. Run `uv run pytest` inside the affected service. For a focused query change, run `uv run pytest tests/unit` from `query/`.

For cross-service changes, run `bash tests/e2e/run.sh` from the root with Docker, uv, and Ollama installed. Use a disposable local stack because the harness seeds test data and stops Elasticsearch and Qdrant on exit.

## Commits and pull requests

Write a short imperative commit subject that names the affected service or behavior. In the pull request, describe the change and list the test commands you ran. Link a related issue when available and include a screenshot for visible changes to `master/ui/`.
