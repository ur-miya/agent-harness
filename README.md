# Long-running agent harness (Temporal)


An event-driven harness for long-running LLM agent jobs: durable state, recovery, external events, deadlines, cancellation, backpressure and fair scheduling.
The agent prepares a report from a collection of documents.


## Stack choice
Temporal (Python SDK) + PostgreSQL. Reasons:
- Durable state and recovery come from Temporal's event history, so the application code focuses on the lifecycle, idempotency and scheduling rules the assignment asks for.
- LLM and tool calls run in Activities; orchestration is a deterministic Workflow.
- Signals and durable timers implement external events and deadlines. Application-level guarantees (implemented in this repo): publication idempotency and reconciliation, event deduplication, race-resolution rule, per-tenant fair scheduling and admission control.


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
The university vLLM endpoint is reachable only from the ITMO network; real-model runs need the
LLM settings in `.env`. Simulator runs need no network access.


## API
| Operation | Endpoint | Status |
|---|---|---|
| Create job (idempotent) | POST /jobs | implemented |
| Get status | GET /jobs/{job_id} | implemented |
| Submit event | POST /jobs/{job_id}/events | planned |
| Cancel | POST /jobs/{job_id}/cancel | planned |


job_id is derived from (tenant_id, idempotency_key), so a repeated create request returns the existing job. Limit: Temporal keeps closed workflows for the namespace retention period (24 hours in the default namespace), so duplicate protection by this mechanism holds within it.

Publisher service (internal): `POST /publications` (idempotent by key) and `GET /publications/by-key/{idempotency_key}` (lookup used for reconciliation).


## Documentation
- State model, events and race-resolution rule: docs/state-model.md


## Delivery, retries and failure handling


Temporal guarantees: workflow state is recorded in the event history (PostgreSQL) and survives worker restarts; Activities are executed at least once, so every Activity with a side effect must be idempotent. Delivery is pull-based: workers poll the task queue `jobs`.


| Activity | start_to_close | heartbeat_timeout | max attempts | backoff | max interval |
|---|---|---|---|---|---|
| fetch_documents | 30 s | 15 s | 4 | 1 s x2 | 10 s |
| extract_info (LLM) | 120 s | 15 s | 4 | 1 s x2 | 10 s |
| generate_draft (LLM) | 120 s | 15 s | 4 | 1 s x2 | 10 s |
| publish_report | 30 s | 15 s | 5 | 1 s x2 | 15 s |
| reconcile_publication | 30 s | 15 s | 3 | 1 s x2 | 5 s |


Error classes: TransientError (timeouts, connection loss, HTTP 5xx/429) is retried within the bounds above; PermanentError (HTTP 4xx, key reuse with a different report) is never retried (`non_retryable_error_types`). LLM client retries are disabled (`max_retries=0`) so all retries are visible to Temporal.

LLM client timeout is `LLM_TIMEOUT_S` (default 90 s), kept below the activity `start_to_close` (120 s) so that a hung call surfaces as a TransientError. Each LLM step requests at most `max_tokens=1024`. The completion `finish_reason` is recorded for every attempt (log line
`step_succeeded`, column `finish_reason` in `activity_attempts`, counter `harness_llm_finish_reason_total`); a `length` finish is observable but does not change the control flow in the current version.

Failure reasons of a FAILED job:
| Reason | Meaning |
|---|---|
| retries_exhausted | an activity used all attempts; for publication, reconciliation confirmed that nothing was committed |
| permanent_error | a non-retryable error; no retries were made |
| publication_outcome_unknown | publication retries are exhausted and the reconciliation lookup also failed, so it is unknown whether the report was published |


Two independent causes of recovery delay after a worker crash:
- heartbeat timeout (15 s) for an Activity that was running when the worker died;
- sticky schedule-to-start timeout for workflow tasks when the worker dies between steps.


Idempotency of the side effect: the publisher service stores `idempotency_key = {job_id}:publish` with a UNIQUE constraint (`INSERT ... ON CONFLICT DO NOTHING`). A repeated request returns the existing publication. If the operation committed but the acknowledgment was lost, the retry is absorbed as a duplicate (`duplicate: true`).


### Publication reconciliation
When `publish_report` exhausts its attempts, the outcome may still be unknown (for example, the effect was committed but every acknowledgment was lost). The workflow then runs the `reconcile_publication` Activity, which looks the publication up by idempotency key:
- found -> the job ends `SUCCEEDED` and `JobResult.reconciled = true`;
- not found -> the absence is confirmed, the job ends FAILED with `retries_exhausted`;
- lookup unavailable -> the job ends FAILED with `publication_outcome_unknown`.


## Fault injection (simulation parameters in `params.sim`)
`latency_s`, `latency_jitter_s`, `transient_error_rate`, `fail_first_attempts`,
`permanent_error_steps`, `lost_ack_first_attempts` (publisher started with `PUBLISHER_ALLOW_CHAOS=1`),
`publish_fail_first_attempts` (publisher outage: request not sent),
`reconcile_fail_first_attempts` (reconciliation lookup failures), `seed`.
Faults are derived from a hash of (seed, job, step, attempt), so they are reproducible across worker restarts.


## Measurements
Every activity attempt is stored in the `activity_attempts` table (database `harness`); an attempt with an empty `outcome` was interrupted (worker killed or cancelled).
Prometheus metrics: worker `:9100/metrics`, API `:8000/metrics`. 
Prometheus: http://localhost:9090, Grafana: http://localhost:3000 (local credentials from docker-compose.yml).


## Experiments (Part 1: fault tolerance)
The experiments use experiment output files and the Temporal UI; they do not need Prometheus or Grafana.
Stop manually started workers and publishers before running them (the scripts start their own).

    PYTHONPATH=src python -m experiments.part1_ack_retries      # lost ACK, retries, reconciliation
    PYTHONPATH=src python -m experiments.part1_series --repeats 3   # full series, 14 scenarios, ~1 h
    PYTHONPATH=src python -m experiments.part1_random           # random errors, 3 seeds x 20 jobs
    PYTHONPATH=src python -m experiments.part1_real_kill        # worker kill on the real LLM (ITMO network)

Scenarios: control runs, worker kill between steps and during an LLM call (short and long downtime), lost acknowledgment (1, 2, 4, 5 attempts), transient errors that recover, retries exhausted, permanent error, publisher outage, reconciliation unavailable.

Results are written to `experiments/results/`: `part1_summary.md`, `part1_runs.csv`, `part1_recovery.png`, `part1_random_summary.md`, `part1_random_runs.csv`, `part1_real_kill_summary.md`, `part1_real_kill_runs.csv`. Process logs go to `experiments/results/logs/` and are not committed.

Key findings (14 scenarios x 9 runs = 126 runs):
- No duplicate logical publication in any run.
- Worker killed during an LLM call: one repeated LLM call; recovery 10.35 s with a short
  downtime and 0.07 s with a long one (determined by the heartbeat timeout).
- Reconciliation turns a false failure after a lost acknowledgment into a success (9/9 runs).
- Random errors at rate 0.5: 48/60 jobs succeeded (0.800, 95 % CI [0.682, 0.882]) vs. 0.798
  predicted; same seeds reproduce identical outcomes.


## Logging
JSON lines with correlation fields job_id, tenant_id, step, attempt, event_id.


## Repository layout
src/harness (api, workflows, activities, sim, scheduler), services/publisher,
tests, scripts, experiments (scenarios and results), infra, docs, report