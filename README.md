# StreamForge Data Engine

Distributed DAG-based ETL & stream processing orchestrator with worker pool, schema contracts, retries, DLQ, and FastAPI telemetry.

## Tech Stack

Python 3.11 · FastAPI · ThreadPoolExecutor · SQLite · Pydantic · Docker · pytest

## Architecture

```mermaid
flowchart LR
    Client[Client / CLI] --> API[FastAPI Layer & Auth]
    API --> Core[Core Engine / Agents]
    Core --> Store[(SQLite / Index)]
```

## Installation & Environment Variables

```bash
git clone https://github.com/Xtalber/streamforge-data-engine.git
cd streamforge-data-engine
pip install -r requirements.txt
uvicorn src.api:app --reload
```

## Testing

```bash
pytest -v
```

## Deployment (Docker)

```bash
docker build -t streamforge-data-engine .
docker run -p 8000:8000 streamforge-data-engine
```

## License

MIT License — see [LICENSE](LICENSE).
