# Long-running agent harness (Temporal)

An event-driven harness for long-running LLM agent jobs: durable state, recovery, external events, deadlines, cancellation, backpressure and fair scheduling.
The agent prepares a report from a collection of documents.

## Stack choice
Temporal (Python SDK) + PostgreSQL. Reasons:
- Durable state and recovery come from Temporal's event history, so the application code focuses on the lifecycle, idempotency and scheduling rules the assignment asks for.
- LLM and tool calls run in Activities; orchestration is a deterministic Workflow.
- Signals and durable timers implement external events and deadlines. Application-level guarantees (implemented in this repo): publication idempotency, event deduplication, race-resolution rule, per-tenant fair scheduling and admission control.

## Architecture
client -> FastAPI -> Temporal Server (PostgreSQL) -> worker (workflows + activities) -> vLLM (real runs) / simulators (experiments) -> publisher service (idempotent side effect)
Observability: structured JSON logs; Prometheus metrics and Grafana dashboards.

## Setup
    python -m venv .venv && source .venv/bin/activate   # Windows Git Bash: .venv/Scripts/activate
    pip install -r requirements.lock.txt
    cp .env.example .env                                # fill in LLM settings, never commit .env
    docker compose -f infra/docker-compose.yml up -d    # Temporal UI: http://localhost:8080
    PYTHONPATH=src python -m harness.worker
    PYTHONPATH=src uvicorn harness.api.app:app --port 8000   # API docs: http://localhost:8000/docs
    pytest -v

Database credentials in infra/docker-compose.yml are local-development only.

## API
| Operation | Endpoint | Status |
|---|---|---|
| Create job (idempotent) | POST /jobs | implemented |
| Get status | GET /jobs/{job_id} | implemented |
| Submit event | POST /jobs/{job_id}/events | planned |
| Cancel | POST /jobs/{job_id}/cancel | planned |

job_id is derived from (tenant_id, idempotency_key), so a repeated create request returns
the existing job. Limit: Temporal keeps closed workflows for the namespace retention period
(24 hours in the default namespace), so duplicate protection by this mechanism holds within it.

## Documentation
- State model, events and race-resolution rule: docs/state-model.md
- Message delivery and retry settings: to be documented with the activities (day 2)

## Logging
JSON lines with correlation fields job_id, tenant_id, step, attempt, event_id.

## Repository layout
src/harness (api, workflows, activities, sim, scheduler), services/publisher,
tests, scripts, experiments, infra, docs, report