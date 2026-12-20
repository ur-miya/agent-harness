# Long-running agent harness (Temporal)


An event-driven harness for long-running LLM agent jobs: durable state, recovery, external events, deadlines, cancellation, backpressure and fair scheduling.
The agent prepares a report from a collection of documents.


## Stack choice
Temporal (Python SDK) + PostgreSQL. Reasons:
- Durable state and recovery come from Temporal's event history, so the application code focuses on the lifecycle, idempotency and scheduling rules the assignment asks for.
- LLM and tool calls run in Activities; orchestration is a deterministic Workflow.
- Updates carry external events (the API gets an explicit outcome per event), and durable timers (`wait_condition` with a timeout) implement deadlines. Application-level guarantees (implemented in this repo): publication idempotency and reconciliation, event deduplication, the race-resolution rule, per-tenant fair scheduling and admission control.


## Architecture
client -> FastAPI (admission gate) -> Temporal Server (PostgreSQL) -> worker (job workflows, dispatcher workflow, activities) -> vLLM (real runs) / simulators (experiments) -> publisher service (idempotent side effect)
Observability: structured JSON logs; Prometheus metrics and Grafana dashboards.


## Setup
    python -m venv .venv && source .venv/bin/activate   # Windows Git Bash: .venv/Scripts/activate
    pip install -r requirements.lock.txt
    cp .env.example .env                                # fill in LLM settings, never commit .env
    docker compose -f infra/docker-compose.yml up -d    # Temporal UI: http://localhost:8080
    # Databases "publisher" and "harness" are created on the first start (infra/postgres/init.sql).
    # For a volume created before this change, run once: PYTHONPATH=src python scripts/init_dbs.py
    # Run each of the next three commands in its own terminal:
    PYTHONPATH=src uvicorn harness.publisher.app:app --port 8001   # publisher (test service)
    PYTHONPATH=src python -m harness.worker
    PYTHONPATH=src uvicorn harness.api.app:app --port 8000         # API docs: http://localhost:8000/docs
    pytest -v                                           # needs the docker compose services

The full test suite takes about 2 minutes; the worker-restart tests download a local Temporal dev server on first use.

Optional environment variables: `TEMPORAL_ADDRESS` (default `localhost:7233`), `PUBLISHER_URL` (default `http://localhost:8001`), `EVENT_RPC_TIMEOUT_S` (default 10, timeout for delivering an event to a workflow). Scheduler settings (`SCHED_*`) are described in "Scheduling and backpressure".
Add `PUBLISHER_ALLOW_CHAOS=1` to the publisher command only for fault-injection experiments.

Database credentials in infra/docker-compose.yml are local-development only.
The ITMO vLLM endpoint is reachable only from the ITMO network; real-model runs need the
LLM settings in `.env`. Simulator runs need no network access.


## API
| Operation | Endpoint | Status |
|---|---|---|
| Create job (idempotent) | POST /jobs | implemented |
| Get status | GET /jobs/{job_id} | implemented |
| Submit event | POST /jobs/{job_id}/events | implemented |
| Cancel | POST /jobs/{job_id}/cancel | implemented |

`job_id` is derived from (tenant_id, idempotency_key), so a repeated create request returns the existing job. Limit: Temporal keeps closed workflows for the namespace retention period (24 hours in the default namespace), so duplicate protection by this mechanism holds within it.

Job creation parameters (`params`): `mode` (`sim` | `real`), `sim` (fault injection, see below), `approval_mode` (`never` default | `always` | `auto`), `hold_in_queue` (boolean, keeps the job in QUEUED until the dispatcher grants a slot), `scheduled` (boolean, default false; every step takes an execution slot from the dispatcher, see "Scheduling and backpressure"). Other fields: `priority` (0..2, default 1), `deadline_seconds` (default 900), `limits` (`max_steps` 8, `max_llm_calls` 4, `max_total_tokens` 20000, `max_revisions` 2). When the queue bound is reached, creating a scheduled job is answered with HTTP 429 (`detail.reason`, `detail.retry_after_s` and a `Retry-After` header); if the dispatcher cannot be queried, with 503 `scheduler unavailable` (also with `Retry-After`). Neither answer creates a job, and a repeated request for a job that already exists returns that job.

`GET /jobs/{job_id}` returns the status and, while the job waits for approval, `approval_id`. For a finished job it also returns `reason`, `detail`, `revisions`, `event_counts`, `event_latencies`, `deadline_overshoot_s`, `cancel_effect`, `late_results_discarded` and, for scheduled jobs, `slot_wait_s` and `slot_waits` (time spent waiting for each slot).

Publisher service (internal): `POST /publications` (idempotent by key) and `GET /publications/by-key/{idempotency_key}` (lookup used for reconciliation).

## State model
States: QUEUED, RUNNING, WAITING_EVENT (non-terminal); SUCCEEDED, FAILED, CANCELLED, TIMED_OUT (terminal). Terminal states never change; any other transition is invalid and rejected.

| From | To | Trigger |
|---|---|---|
| QUEUED | RUNNING | execution slot granted: the first slot from the dispatcher for scheduled jobs; immediately for other jobs unless `hold_in_queue` |
| QUEUED | CANCELLED / TIMED_OUT | cancel / deadline while queued |
| RUNNING | WAITING_EVENT | the agent decides to request approval |
| RUNNING | SUCCEEDED | report published (or confirmed by reconciliation) |
| RUNNING | FAILED | permanent error, retries exhausted, resource limit, publication outcome unknown |
| RUNNING | CANCELLED / TIMED_OUT | cancel / deadline, applied at a step boundary |
| WAITING_EVENT | RUNNING | approval granted, or rejected (a revised draft is generated) |
| WAITING_EVENT | CANCELLED / TIMED_OUT | cancel / deadline |

A scheduled job stays RUNNING between steps while it waits for the next slot; WAITING_EVENT holds no slot.

Agent decision: after every draft a deterministic function of `approval_mode` and the draft metadata returns `finish` or `request_approval` (`auto` requests a review when the draft looks truncated). Resources are bounded by `max_steps`, `max_llm_calls`, `max_total_tokens` and `max_revisions`. Full details: docs/state-model.md.

## Events
Event format (JSON):

    {"event_id": "ev-1", "job_id": "job-...", "type": "approval_decision | cancel",
     "created_at": null, "payload": {...}}

- `approval_decision` payload: `{"approval_id": "...", "decision": "approve | reject", "comment": ""}`; the `approval_id` is shown by `GET /jobs/{job_id}` while the job waits.
- `cancel` payload: `{"reason": ""}`.
- The API records its own receive time; latency metrics use it, not `created_at`.

Every event gets exactly one outcome:

| Outcome | Meaning | Effect |
|---|---|---|
| applied | valid in the current state | state changes or the decision is recorded |
| duplicate | `event_id` already processed | none; the original outcome is reported |
| stale | `approval_id` belongs to a closed request, is unknown, or the request is already decided | none |
| not_applicable | no approval request is pending, or a second cancel arrives | none |
| late | job already terminal, or a cancel was already requested | none |

HTTP: 200 with the outcome; 409 with outcome `late` for a finished job; 404 unknown job; 422 invalid event or `job_id` mismatch; 503 if the worker is unavailable and the event was not processed within `EVENT_RPC_TIMEOUT_S` (retrying with the same `event_id` is safe). The cancel endpoint uses the deterministic `event_id` `cancel:{job_id}`, so a repeated cancel is deduplicated.

Delivery semantics: events are delivered to the workflow as Temporal Updates and processed one at a time by the single deterministic workflow function. Deduplication by `event_id` is part of the workflow state, so it survives worker restarts and API retries.

Deadline: `deadline_at = created_at + deadline_seconds` covers queue time, running steps and waiting for approval. While the job is queued or waiting for approval it is enforced by a durable timer (`wait_condition` with a timeout); between steps it is checked before each step. A running step is not interrupted; the job times out at the next boundary and the overshoot is reported.

Race-resolution rule: at decision points the priority is cancel > deadline > approval decision > step result. Exception: a publication that has already started is carried to completion and never rolled back, so the job is SUCCEEDED and the ignored cancel is reported in `cancel_effect` (`ignored_publication_completed`). Cancellation boundaries and the full rule: docs/state-model.md.

Example (Git Bash):

    curl -s -X POST localhost:8000/jobs -H 'content-type: application/json' \
      -d '{"tenant_id":"t1","idempotency_key":"demo-1","deadline_seconds":600,"params":{"approval_mode":"always"}}'
    curl -s localhost:8000/jobs/JOB_ID          # status WAITING_EVENT and approval_id
    curl -s -X POST localhost:8000/jobs/JOB_ID/events -H 'content-type: application/json' \
      -d '{"event_id":"ev-1","job_id":"JOB_ID","type":"approval_decision","payload":{"approval_id":"APPROVAL_ID","decision":"approve"}}'
    curl -s -X POST localhost:8000/jobs/JOB_ID/cancel -H 'content-type: application/json' -d '{"reason":"demo"}'

## Scheduling and backpressure (Part 3)
Jobs created with `params.scheduled = true` take an execution slot for every activity step (except `reconcile_publication`). A singleton workflow, the dispatcher (`src/harness/scheduler/dispatcher.py`, workflow id `dispatcher`), owns the queue and grants slots through signals. The policy is a pure Python core (`src/harness/scheduler/core.py`) that is tested without Temporal. The API (`src/harness/api/scheduling.py`) starts the dispatcher, rejects new jobs when the queue bound is reached and exports the queue metrics. Jobs without the flag run as before.

- Policies: `fifo` (one shared queue) and `fair` (deficit round robin over tenants; the cost of a step is its estimated duration in seconds, per-tenant weights; inside a tenant, priority with aging protects low-priority jobs from starvation).
- Limits: `max_active` concurrent steps in total and optionally per tenant. A slot is held during activity retries and is released after the step, or when the job leaves the queue (deadline, cancel). A slot that is never released is reclaimed after a lease derived from the step timeouts.
- A job waiting for approval holds no slot. A job that waits for a slot is removed from the queue at its deadline or on cancel; queue time counts against the deadline.
- Admission: the API decides from the dispatcher statistics (polled about once per second, plus its own count of jobs admitted since). When the number of queued step requests reaches `max_queued` (or `max_queued_per_tenant`), `POST /jobs` answers 429 with the reason (`queue_full`, `tenant_queue_full`) and creates no job; if the dispatcher is unreachable, it answers 503. The bound is soft: steps of accepted jobs are never refused.
- Persistence: the dispatcher state is in the history of its workflow; the workflow continues as new at 5000 history events (`max_history_events` in `DispatcherConfig`) with a snapshot of the queue, the slots and the fairness credits. Killing the worker does not lose the queue (experiment below). Terminating the dispatcher workflow does lose it: waiting jobs then end at their deadlines.

Settings are read from the environment when the API starts the dispatcher. A running dispatcher keeps its configuration until it is terminated (Temporal UI) or replaced; the Part 3 experiments replace it with their own.

| Variable | Default | Meaning |
|---|---|---|
| `SCHEDULER_ENABLED` | `1` | start the dispatcher and the queue metrics poller with the API |
| `SCHED_POLICY` | `fair` | `fair` or `fifo` |
| `SCHED_MAX_ACTIVE` | `4` | concurrently executing steps, all tenants |
| `SCHED_MAX_ACTIVE_PER_TENANT` | `2` | concurrently executing steps per tenant |
| `SCHED_MAX_QUEUED` | `200` | queued step requests, all tenants (admission bound) |
| `SCHED_MAX_QUEUED_PER_TENANT` | `100` | queued step requests per tenant |
| `SCHED_QUANTUM_S` | `1.0` | credit per visit in seconds of work at weight 1 |
| `SCHED_AGING_S` | `30` | waiting time that raises the priority of a request by one level |
| `SCHED_WEIGHTS` | `{}` | JSON object, tenant to weight (default weight 1) |

Metrics (API, `:8000/metrics`): `harness_sched_queue_length`, `harness_sched_queue_length_by_tenant`, `harness_sched_active_steps`, `harness_sched_active_steps_by_tenant`, `harness_sched_oldest_queued_age_seconds`, `harness_sched_granted_cost_seconds_total`, `harness_sched_granted_steps_total`, `harness_sched_leases_expired_total`, `harness_jobs_rejected_total{tenant_id,reason}`. The Grafana dashboard "Harness: scheduler and backpressure" (`infra/grafana/dashboards/scheduler.json`) is provisioned automatically; its queries select `job="api"` because the worker process registers the same metric names without updating them.

Automated checks: `tests/test_scheduler_core.py` (policies, limits, aging, admission, leases, snapshot), `tests/test_dispatcher.py` (global and per-tenant concurrency limits, approval waits without a slot, deadline and cancel while queued, quiet tenant finishes earlier under FAIR, admission and statistics queries, continue-as-new with queue and slots; runs against a local Temporal dev server), `tests/test_scheduling_api.py` (admission gate: accept, 429, 503, cached and stale statistics; queue metrics; configuration from the environment), `tests/test_part3_experiment.py` (workload generator, analysis), `tests/test_dashboard.py` (valid dashboard JSON, every metric it uses is exported).

## Documentation
- Report (environment, results of Parts 1-3, answers to the required questions, reproduction): docs/report.md
- State model, events and race-resolution rule: docs/state-model.md
- Map from guarantees to automated tests: docs/tests.md
- Dashboard screenshots and charts used in the Part 3 report: docs/figures/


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
| step_limit_exceeded, llm_call_limit_exceeded, token_budget_exceeded | a resource bound was exceeded |
| revision_limit_exceeded | the reviewer rejected the draft more times than `max_revisions` allows |
| invalid_agent_action | the agent decision was invalid (for example an unknown `approval_mode`) |
| dispatcher_unavailable | a scheduled job could not send a slot request to the dispatcher |

TIMED_OUT jobs carry the reason `deadline_exceeded`; CANCELLED jobs carry `cancel_requested`.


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
Prometheus: http://localhost:9090, Grafana: http://localhost:3000 (local credentials from docker-compose.yml). Prometheus scrapes the API on `host.docker.internal:8000` and the worker on `:9100` every 5 s.

API metrics for events: `harness_events_total{type,outcome}`, `harness_events_invalid_total`, `harness_event_ack_seconds`. The latency between receiving an event and the state transition is returned per job in `event_latencies`. Scheduler metrics are listed in "Scheduling and backpressure".


## Experiments (Part 1: fault tolerance)
The experiments use experiment output files and the Temporal UI; they do not need Prometheus or Grafana.
Stop manually started workers and publishers before running them (the scripts start their own).

    PYTHONPATH=src python -m experiments.part1_ack_retries      # lost ACK, retries, reconciliation
    PYTHONPATH=src python -m experiments.part1_series --repeats 3   # full series, 14 scenarios, ~1 h
    PYTHONPATH=src python -m experiments.part1_random         # random errors, 3 seeds x 20 jobs
    PYTHONPATH=src python -m experiments.part1_real_kill        # worker kill on the real LLM (ITMO network)

Scenarios: control runs, worker kill between steps and during an LLM call (short and long downtime), lost acknowledgment (1, 2, 4, 5 attempts), transient errors that recover, retries exhausted, permanent error, publisher outage, reconciliation unavailable. The worker-kill scenarios are part of `part1_series`; `python -m experiments.part1_kill` runs only them (a few minutes). `python -m experiments.part2_timeline JOB_ID` prints the event history of a job (see the report, Part 1, section 4).

Results are written to `experiments/results/`: `part1_summary.md`, `part1_runs.csv`, `part1_recovery.png`, `part1_random_summary.md`, `part1_random_runs.csv`, `part1_real_kill_summary.md`, `part1_real_kill_runs.csv`. Process logs go to `experiments/results/logs/` and are not committed.

Key findings (14 scenarios x 9 runs = 126 runs):
- No duplicate logical publication in any run.
- Worker killed during an LLM call: one repeated LLM call; recovery 10.35 s with a short downtime and 0.07 s with a long one (determined by the heartbeat timeout).
- Worker killed between steps: no repeated work; the 4 s recovery is explained by the 10 s sticky-queue timeout of the workflow task that was addressed to the killed worker (event history in `experiments/results/part1_kill_between_steps_timeline.txt`).
- Reconciliation turns a false failure after a lost acknowledgment into a success (9/9 runs).
- Random errors at rate 0.5: 48/60 jobs succeeded (0.800, 95 % CI [0.682, 0.882]) vs. 0.798 predicted; same seeds reproduce identical outcomes.

## Experiments (Part 2: events, deadlines, cancellation)
Start the infrastructure with `docker compose -f infra/docker-compose.yml up -d`. The scripts start their own API, worker and publisher, so ports 8000, 8001 and 9100 must be free. Raw rows and summary tables are written to `experiments/results/part2_*.csv` and `part2_*_summary.md`.

    PYTHONPATH=src python -m experiments.part2_events               # 6 event scenarios, 10 runs each
    PYTHONPATH=src python -m experiments.part2_cancel               # 5 cancellation cases, 10 runs each
    PYTHONPATH=src python -m experiments.part2_race --n 50 --seed 7   # race resolution
    PYTHONPATH=src python -m experiments.part2_restart --n 10         # worker restart while waiting
    PYTHONPATH=src python -m experiments.part2_real --n 3             # real LLM, needs VLLM_* in .env

`experiments/part2_timeline.py JOB_ID` prints the Temporal event history of a job with relative timestamps. The two worker-restart tests run against a local Temporal dev server (`WorkflowEnvironment.start_local`), which is downloaded on first use.

## Experiments (Part 3: backpressure and fair scheduling)
The scripts start their own API, worker and publisher (ports 8000, 8001 and 9100 must be free) and replace the dispatcher with their own configuration. All load goes through the HTTP API with the simulator; raw rows, samples and summaries are written to `experiments/results/part3_*`. To watch a run, open the Grafana dashboard "Harness: scheduler and backpressure" (Prometheus and Grafana from `docker compose`). Workload: 16 slots, three tenants (60 / 25 / 15 % of arrivals), short jobs (steps of about 1 s) and long jobs (steps of about 10 s), three phases (steady, burst at 2x capacity, recovery), identical arrival streams for both policies, seeds recorded.

    PYTHONPATH=src python -m experiments.part3_load --calibrate                          # capacity and per-step overhead
    PYTHONPATH=src python -m experiments.part3_load --overhead-s 0.5 --seeds 101,102,103   # FIFO vs FAIR
    PYTHONPATH=src python -m experiments.part3_load --overhead-s 0.5 --seeds 104,105 --out part3_seeds45 --merge-with part3_load   # two more seeds, 5 runs per policy
    PYTHONPATH=src python -m experiments.part3_load --overhead-s 0.5 --seeds 101,102,103 --arms fifo+cap8,fair+cap8 --out part3_cap --merge-with part3_load   # per-tenant cap of 8 slots
    PYTHONPATH=src python -m experiments.part3_load --overhead-s 0.5 --seeds 101,102,103 --deadline-scale 0.5 --out part3_deadline   # deadlines 30 s and 150 s
    PYTHONPATH=src python -m experiments.part3_load --shares                              # work shares, equal and unequal weights
    PYTHONPATH=src python -m experiments.part3_restart                                   # worker kill with a non-empty queue

Key findings (5 runs per policy, 16 slots):
- FAIR lowered the p95 waiting time of the lightest tenant from 43.3 s to 9.3 s (short jobs, n = 89) and from 34.6 s to 10.9 s (long jobs, n = 44) at the same throughput (170.0 vs 166.8 completed jobs per run). For the other tenants the differences are within the spread between runs.
- With deadlines halved, 20 of 56 short jobs of the lightest tenant expired under FIFO and none under FAIR.
- Under saturation the granted work shares match the configured weights within 0.3 points (equal weights) and 6.7 points (weights 1:2:4).
- Worker killed while 26 requests were queued and 4 steps ran (3 runs): all 90 jobs finished, no duplicate publication, the slot limit was never exceeded, no slot leaked; finishing took 15.8 s longer than without the kill (8 s of it downtime).
- Limits: the dispatcher saturated at about 7 steps/s in a run with shorter steps; steps are not preempted, so a short job can wait for the end of a running long step (about 10-12 s); steps inside one tenant are served in arrival order.


## Logging
All processes write JSON lines to stdout (structlog); the standard-library loggers used by Temporal workflows and activities go through the same formatter.
- Activity logs (`step_started`, `step_succeeded`, `step_failed`): `job_id`, `tenant_id`, `step`, `attempt`, duration, error type.
- API logs (`job_created`, `job_create_duplicate`, `event_delivered`, `event_late`): `job_id`, `tenant_id` or `event_id`.
- Workflow logs (`state_transition`, `event_handled`, `approval_requested`, `event_applied`): `job_id` (and `event_id` in `event_handled`) in the message; the `temporal_workflow` field holds `workflow_id` (equal to `job_id`), `run_id` and `workflow_type`. Temporal does not write workflow logs during replay.
Experiment runs keep the process logs in `experiments/results/logs/` (not committed). To follow one job: `grep JOB_ID experiments/results/logs/worker-*.log`.


## Repository layout
src/harness (api, workflows, activities, publisher, sim, scheduler, events.py, agent_policy.py, logging_setup.py, metrics.py),
tests (unit and integration tests; map to guarantees in docs/tests.md), scripts (LLM connectivity checks, database init, attempt log viewer),
experiments (scenarios and results), infra (docker compose, Prometheus, Grafana dashboards), docs (report, state model, test map, figures)
