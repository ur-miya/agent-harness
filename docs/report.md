# Long-running agent harness on Temporal: report

An event-driven harness for long-running LLM agent jobs (report preparation from a document collection) built on Temporal (Python SDK) and PostgreSQL. This report covers Part 1 (restart, retries, idempotent side effects), Part 2 (events, deadlines, cancellation, races), Part 3 (backpressure and fair scheduling), the answers to the required questions and the reproduction commands.

## Contents

1. Part 1. Fault tolerance
2. Part 2. Event-driven job lifecycle
3. Part 3. Backpressure and fair scheduling
4. Answers to the required questions
5. Reproduction
6. Cross-cutting limitations

## Environment and conventions

- Windows 11 laptop, 8 CPU, no GPU, one worker process; Python 3.13.14, temporalio 1.38.0, Temporal server 1.29.3, PostgreSQL 16, Prometheus v3.17.0, Grafana 13.4.0. Dependencies are pinned in `requirements.lock.txt`; delivery, retry and timeout settings are in the README section "Delivery, retries and failure handling".
- Real-model and simulated results are reported separately: the deterministic simulator is used for failure scenarios and load experiments; real-model runs (ITMO vLLM server serving qwen3.8-27b, accessed through its OpenAI-compatible API) are in Part 1 section 5 and Part 2 section 3.6.
- Raw measurements are in `experiments/results/` (CSV, JSON, summaries, charts); random seeds are recorded in the result files. The map from guarantees to automated tests is in `docs/tests.md`.

# Part 1. Fault tolerance: restart, retries, idempotent publication

All results in this section come from the deterministic LLM/tool simulator unless stated otherwise; the real-model runs are reported separately in section 5. The publisher is the real test service backed by PostgreSQL.

## 1. Setup

Windows 11 laptop, 8 CPU, no GPU, Python 3.13.14, temporalio 1.38.0, fastapi 0.168.2, uvicorn 0.58.0, httpx 0.29.0, psycopg 3.3.10, prometheus-client 0.27.0, pandas 3.1.2 (`experiments/results/environment.json`). One worker process. Seeds 101, 202, 303; every scenario was run 3 times per seed (9 runs). Heartbeat timeout of LLM steps: 15 s. Kill scenarios use a latency jitter of 0.3 s.

Steps, persisted results, timeouts, attempt limits and backoff are documented in the README section "Delivery, retries and failure handling"; the injected faults in "Fault injection".

## 2. Measured quantities

All counters are computed from the per-attempt table in PostgreSQL (one row per activity attempt) and from the publisher.

- `Attempts`: number of activity attempts (rows in the attempt table).
- `Repeated LLM / tool / publish`: attempts of that kind minus the number of distinct steps of that kind, i.e. how many times work was executed again.
- `Publisher requests` and `Logical publications`: requests received by the publisher and distinct publications stored for the job. A duplicate would be `logical publications - 1`.
- `Extra tokens (est.)`: for each LLM step, (attempts - 1) x tokens of the successful attempt. This is an estimate: tokens of an interrupted call are not observable on the client.
- Monetary cost: not computed, because the ITMO vLLM server is accessed with a provided token and no per-token price applies; additional tokens are reported instead.
- `Duration`: workflow start to close time from Temporal, so it includes worker downtime.
- `Recovery`: time from the moment the replacement worker reported ready to the start of the first activity attempt after that moment. It is not measured from the crash.

## 3. Results (14 scenarios x 9 runs = 126 runs)

| Scenario | Outcome (9/9 runs) | Duration, s | Attempts | Repeated LLM | Repeated tool | Repeated publish | Publisher requests | Logical publications | Extra tokens (est.) |
|---|---|---|---|---|---|---|---|---|---|
| gap_control | SUCCEEDED | 22.88 ± 0.19 | 4 | 0 | 0 | 0 | 1 | 1 | 0 |
| kill_between_steps | SUCCEEDED | 32.83 ± 0.21 | 4 | 0 | 0 | 0 | 1 | 1 | 0 |
| llm_control | SUCCEEDED | 13.75 ± 0.15 | 4 | 0 | 0 | 0 | 1 | 1 | 0 |
| kill_llm_short_downtime | SUCCEEDED | 30.66 ± 0.16 | 5 | 1 | 0 | 0 | 1 | 1 | 222 |
| kill_llm_long_downtime | SUCCEEDED | 38.38 ± 0.22 | 5 | 1 | 0 | 0 | 1 | 1 | 222 |
| lost_ack_1 | SUCCEEDED | 3.26 ± 0.04 | 5 | 0 | 0 | 1 | 2 | 1 | 0 |
| lost_ack_2 | SUCCEEDED | 5.71 ± 0.05 | 6 | 0 | 0 | 2 | 3 | 1 | 0 |
| lost_ack_4 | SUCCEEDED | 18.79 ± 0.09 | 8 | 0 | 0 | 4 | 5 | 1 | 0 |
| lost_ack_5 | SUCCEEDED (reconciled 9/9) | 19.57 ± 0.13 | 9 | 0 | 0 | 4 | 5 | 1 | 0 |
| transient_recovers | SUCCEEDED | 33.83 ± 0.08 | 16 | 6 | 3 | 3 | 1 | 1 | 1608 |
| retries_exhausted | FAILED (retries_exhausted) | 8.57 ± 0.08 | 4 | 0 | 3 | 0 | 0 | 0 | 0 |
| permanent_error | FAILED (permanent_error) | 0.96 ± 0.07 | 2 | 0 | 0 | 0 | 0 | 0 | 0 |
| publish_outage | FAILED (retries_exhausted) | 17.24 ± 0.11 | 9 | 0 | 0 | 4 | 0 | 0 | 0 |
| reconcile_unavailable | FAILED (publication_outcome_unknown) | 22.22 ± 0.11 | 11 | 0 | 0 | 4 | 5 | 1 | 0 |

Outcome counters were identical in all 9 repetitions of every scenario (sigma = 0); only timing varied (sigma <= 0.22 s). Across all 126 runs no logical publication was duplicated.

## 4. Worker termination

| Scenario | Worker killed | Downtime | Duration, s | Recovery, s |
|---|---|---|---|---|
| kill_between_steps (control: gap_control 22.88) | after `extract_info` succeeded, 1.0 s later | 8.0 s | 32.83 | 4.00 ± 0.11 |
| kill_llm_short_downtime (control: llm_control 13.75) | during `generate_draft`, 1.5 s into the call | 2.0 s | 30.66 | 10.35 ± 0.06 |
| kill_llm_long_downtime (control: llm_control 13.75) | during `generate_draft`, 1.5 s into the call | 20.0 s (heartbeat timeout + 5 s) | 38.38 | 0.07 ± 0.01 |

- A crash between two steps repeated no work (0 repeated calls, 0 extra tokens). The job resumed on the replacement worker without any manual state change.
- A crash inside an LLM call caused exactly one repeated LLM call (222 simulated tokens). Recovery is governed by the heartbeat timeout: with a 2 s downtime the interrupted attempt was only detected after the 15 s timeout (recovery 10.35 s after the new worker was ready); when the new worker started after the timeout had already expired, recovery took 0.07 s.
- The 4.00 s recovery of `kill_between_steps` is explained by the workflow history of a repeated run (job `exp-kill_between_steps-32c170dd`, recovery 3.84 s, file `experiments/results/part1_kill_between_steps_timeline.txt`). The durable 6 s timer fired on the server at t = 14.40 s while no worker was alive, and the resulting workflow task was scheduled for the sticky queue of the killed worker. No worker polled it, and it timed out exactly 10.00 s later (`WORKFLOW_TASK_TIMED_OUT` at t = 24.41 s, consistent with the default 10 s sticky schedule-to-start timeout); the task was then rescheduled, picked up by the replacement worker 9 ms later, and the next activity started at t = 24.47 s. The replacement worker had been ready for about 3.8 s by then. `extract_info` was executed once, so no work was repeated. The delay is therefore a Temporal sticky-queue timeout, not a property of the agent; the Python SDK exposes it as a worker setting, but it was left at its default in all experiments, and the effect of lowering it was not measured.

![Recovery time after worker termination](../experiments/results/part1_recovery.png)

## 5. Real model

The same kill scenarios were run against an available ITMO vLLM server serving qwen3.8-27b (n = 3 per scenario).

| Scenario | Duration, s | Recovery, s | Attempts | Repeated LLM | Extra tokens (est.) | Tokens reported by the job |
|---|---|---|---|---|---|---|
| real_control | 6.23 ± 0.62 | - | 4 | 0 | 0 | 969.33 ± 75.04 |
| real_kill_short_downtime | 24.07 ± 1.48 | 10.74 ± 0.05 | 5 | 1 | 597.67 ± 107.52 | 1024.67 ± 135.98 |
| real_kill_long_downtime | 33.60 ± 1.86 | 0.08 ± 0.01 | 5 | 1 | 627.00 ± 10.15 | 1090.00 ± 24.52 |

Attempt counts and recovery times match the simulator. The tokens reported by the job grow by far less than the estimate of repeated tokens (+55 and +121 against a control spread of 75). This is consistent with the interrupted call never returning its usage to the client, so wasted tokens are visible only through the estimate.

## 6. Retries, reconciliation and what may be repeated

- Transient errors are retried with bounded exponential backoff; permanent errors are not retried (`permanent_error`: 2 attempts in total, 0.96 s).
- Publish retries use exponential backoff: the measured gaps between consecutive attempts were 1.5, 2.5, 4.5 and 8.5 s (nominally 1, 2, 4 and 8 s plus about 0.5 s of per-attempt overhead; `part1_ack_retries`).
- Lost acknowledgment: the repeated publish request carries the same idempotency key, so the publisher returns the existing publication (`lost_ack_1/2/4`: 1 logical publication for 2/3/5 requests).
- After the publish retry budget is exhausted the workflow asks the publisher for the key (`reconcile_publication`). A found publication turns a false failure into success (`lost_ack_5`, 9/9); a confirmed absence gives `retries_exhausted` (`publish_outage`); an unreachable lookup gives `publication_outcome_unknown` (`reconcile_unavailable`), where a publication exists (1 logical publication) but the job honestly reports that the outcome could not be verified.
- Random faults with a per-attempt error rate of 0.5: 48 of 60 jobs succeeded (0.800, Wilson 95% CI [0.682, 0.882]) against a theoretical 0.798; 6.77 mean attempts against 6.90 predicted; two runs with the same seeds produced identical outcomes.

| Operation | May run more than once? | Consequence |
|---|---|---|
| LLM call | Yes (retry, worker crash) | extra tokens and latency, no external effect |
| Tool call (document fetch) | Yes | extra latency, read-only |
| Publish request | Yes (lost ack, retry, crash) | absorbed by the idempotency key: one logical publication |
| Logical publication | No | verified in 126 runs: 0 duplicates |

# Part 2. Event-driven job lifecycle

Environment: Windows laptop without GPU, Python 3.13.14, temporalio 1.38.0, Temporal Server and PostgreSQL in Docker, FastAPI API (:8000), worker metrics on :9100. Simulator runs use the deterministic LLM/tool simulator (seed 42); the race experiments use seed 7. The real-model run uses a vLLM server serving `qwen3.8-27b`. Simulated and real-model results are reported separately.

## 1. Design

### 1.1 State model

| State | Meaning | Terminal |
|---|---|---|
| `QUEUED` | accepted, waiting for an execution slot | no |
| `RUNNING` | a step is executing or the next step is being chosen | no |
| `WAITING_EVENT` | an approval request is open; the workflow waits without occupying an LLM/tool execution slot | no |
| `SUCCEEDED` | the report is published | yes |
| `FAILED` | permanent error, exhausted retries, or a step/token limit | yes |
| `CANCELLED` | cancellation was requested and honoured | yes |
| `TIMED_OUT` | the deadline expired (reason `deadline_exceeded`) | yes |

Transitions are validated by `can_transition`; an invalid transition raises inside the workflow. Across all experiments no invalid transition occurred (0 failed workflow tasks) and no run changed or repeated its terminal state.

### 1.2 Events and processing rules

Every event carries a unique `event_id`, the `job_id`, a type (`approval_decision` or `cancel`), a creation time and a payload. An approval payload contains `approval_id`, `decision` (`approve` or `reject`) and an optional `comment`. Events are delivered with a Temporal Update (`submit_event`), so the client receives a synchronous acknowledgment with one of these outcomes:

| Outcome | Meaning | HTTP |
|---|---|---|
| `applied` | the event changed the job | 200 |
| `duplicate` | the `event_id` was already processed; no second transition, the original outcome is reported | 200 |
| `stale` | the approval request is closed, the `approval_id` does not match the open request, or the request is already decided | 200 |
| `not_applicable` | no approval request is pending, or a second cancellation arrives | 200 |
| `late` | the job is already terminal (its state is unchanged), or a cancellation has already been requested | 409 if the job is terminal, 200 otherwise |

Deduplication is application code: the event ledger inside the workflow keeps the processed `event_id` set and the counters that feed the metrics. A malformed event (empty id, unknown type) is rejected by the update validator before it enters the history.

### 1.3 Deadline enforcement

The deadline is an absolute timestamp (`deadline_at`) fixed at job creation, so time spent in the queue and while waiting for approval counts. It is enforced in three places: the wait for an execution slot, the wait for approval (`wait_condition` with a timeout equal to the remaining time), and a check before every step. The deadline is a durable server-side timer, so it survives worker restarts.

### 1.4 Race-resolution rule

At every decision point the priority is `cancel > deadline > approval/rejection > step result`. One exception protects completed side effects: once the publication step has started, it is never abandoned. If a cancellation arrives after that point the job ends as `SUCCEEDED` with `cancel_effect = ignored_publication_completed`, and no compensation is performed because the publication is idempotent and harmless. A cancellation that arrives after the job is terminal is acknowledged as `late` and changes nothing.

The rule is implemented by evaluating the same checks in one single-threaded workflow loop: updates are applied in delivery order, and the main coroutine evaluates `cancel_requested` first, the deadline second, the decision third. Concurrent events delivered in one workflow task therefore resolve deterministically.

### 1.5 Cancellation boundaries

| Job is | What happens |
|---|---|
| queued or waiting for approval | the wait wakes up immediately and the job becomes `CANCELLED` |
| between steps | no new step is started |
| inside an LLM/tool step | the call is not interrupted; its result is discarded and counted (`late_results_discarded`); no further step starts |
| inside the publication step | the publication completes (retries included); the job ends `SUCCEEDED`, the cancellation is ignored |

No compensation is needed: every step before publication is read-only or recomputable, and the publication is protected by an idempotency key.

## 2. Experiments

All scripts are in `experiments/` and write raw rows to `experiments/results/*.csv` and tables to `*_summary.md`. Run order and commands:

| Script | Content | Runs |
|---|---|---|
| `part2_events` | 6 event scenarios, 10 runs each | 60 |
| `part2_cancel` | 5 cancellation scenarios, 10 runs each | 50 |
| `part2_race` | approve vs cancel (with and without pause), approve vs deadline, 10 simultaneous pairs | 160 |
| `part2_restart` | worker restart while waiting, 2 scenarios, 10 runs each | 20 |
| `part2_real` | real LLM, 3 scenarios, 3 runs each | 9 |

## 3. Results (simulator)

### 3.1 Events, duplicates and late events (N = 10 per scenario)

| Scenario | Final state | API outcomes | Publications |
|---|---|---|---|
| approval arrives on time | `SUCCEEDED` ×10 | applied | 1 |
| no approval, deadline passes | `TIMED_OUT` ×10 | (none) | 0 |
| same event delivered 3 times | `SUCCEEDED` ×10 | applied, duplicate, duplicate | 1 |
| approval after timeout | `TIMED_OUT` ×10 | late (409) | 0 |
| approval after cancellation | `CANCELLED` ×10 | cancel applied, 2 × late (409) | 0 |
| events in an inappropriate state | `SUCCEEDED` ×10 | not_applicable, stale, applied | 1 |

All 60 runs passed. Totals over the 60 runs: applied 40, duplicate 20, late 30, stale 10, not_applicable 10. The same totals were read independently from the Prometheus counter `harness_events_total`. Invalid transitions (failed workflow tasks): 0. Runs with a changed or repeated terminal state: 0. Deadline enforcement: the job reached `TIMED_OUT` 0.07 ± 0.03 s after the deadline; the client observed the timeout 0.19 ± 0.04 s after it.

### 3.2 Event-to-transition latency

| Event | Measure | n | p50 (s) | p95 (s) | max (s) |
|---|---|---|---|---|---|
| approval decision | workflow: receipt → transition | 30 | 0.0104 | 0.0491 | 0.0563 |
| approval decision | client round trip (HTTP ack) | 30 | 0.0353 | 0.0975 | 0.1032 |
| cancel | workflow: receipt → transition | 10 | 0.0069 | 0.0335 | 0.0438 |
| cancel | client round trip (HTTP ack) | 10 | 0.0384 | 0.0835 | 0.1042 |

With n = 10–30 the p95 is close to the maximum and should be read as an indication, not a stable estimate.

### 3.3 Time until processing actually stops after cancellation (N = 10 per case)

| Case | Final state / effect | Stop time p50 / p95 / max (s) | Workflow cancel latency p50 / p95 (s) | Late results discarded (0 / 1 runs) |
|---|---|---|---|---|
| cancel while queued | `CANCELLED` | 0.123 / 0.150 / 0.150 | 0.0046 / 0.038 | 10 / 0 |
| cancel while waiting for approval | `CANCELLED` | 0.073 / 0.206 / 0.212 | 0.0046 / 0.042 | 10 / 0 |
| cancel between steps | `CANCELLED` | 0.104 / 0.166 / 0.193 | 0.027 / 0.049 | 5 / 5 |
| cancel during an LLM step | `CANCELLED` | 2.670 / 2.757 / 2.772 | 2.523 / 2.572 | 0 / 10 |
| cancel during publication | `SUCCEEDED`, `ignored_publication_completed` | 4.520 / 4.681 / 4.744 | not applicable | 10 / 0 |

In the "between steps" case the cancellation either arrived in the pause between two steps (5 runs) or overtook delivery of the previous step's result (5 runs); the outcome (`CANCELLED`, next step not started) is the same, only the counter of discarded results differs. For the LLM step the stop time is the remainder of the running call, because the call is not interrupted. For the publication case the value is the time until the publication, including its retries, finished.

### 3.4 Races

All 160 runs satisfied the invariants and the history of every run shows exactly one terminal event and no failed workflow task.

Invariants checked per run: `SUCCEEDED` if and only if the publication step started; a cancellation acknowledged as applied before the publication started gives `CANCELLED`; applied after it started gives `SUCCEEDED` with `ignored_publication_completed`; an approval answered `late` implies `CANCELLED` (or `TIMED_OUT` in the deadline family); `TIMED_OUT` implies no publication.

| Family (N = 50 each) | Offset range | Result | Where the outcome flips |
|---|---|---|---|
| approve vs cancel, pause of 0.3 s between steps | cancel sent −0.15 … +1.6 s relative to approval | 33 `CANCELLED`, 17 `SUCCEEDED` (16 ignored, 1 late cancel) | between +0.5 and +0.9 s: 10 `CANCELLED`, 4 `SUCCEEDED`; after +0.9 s all 13 `SUCCEEDED` |
| approve vs cancel, no pause | −0.1 … +0.3 s | 22 `CANCELLED`, 28 `SUCCEEDED` (all ignored) | at 0: up to −0.03 s all 15 `CANCELLED`; after +0.03 s all 27 `SUCCEEDED`; ±0.03 s: 7 / 1 |
| approve vs deadline | approval sent −0.25 … +0.25 s relative to the deadline | 23 `SUCCEEDED`, 27 `TIMED_OUT` | at 0: before −0.1 s all 13 `SUCCEEDED`; (−0.1, 0] s: 10 `SUCCEEDED`, 1 `TIMED_OUT`; after 0 all 26 `TIMED_OUT` |
| approve and cancel in one workflow task (10 pairs) | worker stopped, both requests queued, worker restarted | 10 `CANCELLED`, 0 publications | not applicable |

Direct evidence of the priority rules: in 8 runs an approval was acknowledged as applied but the job still ended `CANCELLED` and no approval latency was recorded (cancel won inside the same decision point: 1 + 2 in the approve-vs-cancel families and 5 of the 10 simultaneous pairs); in 3 runs an approval was applied but the deadline won (`TIMED_OUT`). In the other 5 simultaneous pairs the cancellation was processed first and the approval was answered `late`. Both orders are allowed by the rule.

### 3.5 Worker restart while waiting (N = 10 per scenario)

| Scenario | Result | Time from worker ready to resumed processing, p50 / p95 / max (s) | Publications |
|---|---|---|---|
| restart, then approve | 10/10 `SUCCEEDED`; `approval_id` and `deadline_at` unchanged; each step executed exactly once | 7.23 / 7.46 / 7.63 (first answered status query) | 10 |
| deadline passes while the worker is down | 10/10 `TIMED_OUT` with reason `deadline_exceeded`; a late approval is answered 409 `late` | 0.37 / 2.40 / 2.43 (to terminal state) | 0 |

The deadline timer lives on the server, so the deadline is honoured on time, but the terminal state is recorded only after a worker returns and replays the history. The difference between the two scenarios (about 7 s versus under 0.4 s) is consistent with sticky task-queue routing: after a short outage the server still routes the task to the dead worker's sticky queue until its schedule-to-start timeout; after a longer outage it falls back immediately. The workflow history of a worker kill between steps in Part 1 (section 4) shows a workflow task that timed out exactly 10 s after it was scheduled on the killed worker's sticky queue, which supports the explanation for that scenario; it was not checked for these restart runs.

### 3.6 Real LLM run (`qwen3.8-27b`, N = 3 per scenario)

| Scenario | Final state | Total time (s) | `extract_info` / `generate_draft` (s) | Draft tokens | Notes |
|---|---|---|---|---|---|
| approve on time | `SUCCEEDED` ×3 | 9.49, 10.62, 9.69 | 3.48–3.95 / 4.37–5.25 | 337, 379, 330 | approval → transition 3.1–3.9 ms (workflow side); 1 publication each |
| auto mode | `SUCCEEDED` ×3 | 10.65, 9.62, 9.79 | 3.43–3.85 / 4.62–5.45 | 401, 351, 364 | below the 1024-token threshold, so no approval was requested |
| cancel during the LLM call | `CANCELLED` ×3 | 4.07, 3.74, 4.66 | 3.27–4.14 / – | 0 | stop time 3.49, 3.17, 4.09 s; discarded results 1 each; 0 publications |

With n = 3 only absolute values are meaningful. The stop time after cancellation equals the remainder of the running model call, in line with the cancellation boundaries in Section 1.5.

## 4. Answers to the report questions (Part 2)

**How are races between cancellation, deadline expiry and completion resolved?** By the fixed priority `cancel > deadline > approval > step result` evaluated at each decision point inside the single-threaded workflow loop, with the exception that a started publication is never abandoned (Sections 1.4 and 3.4).

**Which guarantees come from the infrastructure and which from application code?** Temporal provides the durable event history, durable timers, replay after worker loss, and delivery of updates. The application code provides event deduplication by `event_id`, correlation of decisions with `approval_id`, the transition table, deadline checks at step boundaries, the race rule and the cancellation boundaries.

**Where is job state stored?** In the Temporal event history persisted in PostgreSQL; the workflow state (open approval, processed event ids, cancel flag) is rebuilt by replay.

**What ensures the waiting state survives a restart?** The wait is a workflow condition with a server-side timeout, not an occupied activity slot; restart experiments (Section 3.5) confirm that the state, the `approval_id` and the deadline are preserved.

## 5. Automated checks (Part 2 guarantees)

| Test | Guarantee |
|---|---|
| `test_approval_on_time_continues_the_job` | approval correlated with the open request resumes and completes the job |
| `test_missing_approval_times_out_at_deadline` | no approval leads to `TIMED_OUT` with no publication |
| `test_approval_before_deadline_still_succeeds` | an on-time approval beats the deadline |
| `test_expired_deadline_stops_job_before_first_step` | an already expired deadline stops the job before any step |
| `test_deadline_is_checked_at_step_boundary` | the deadline is checked between steps |
| `test_queued_job_times_out_at_deadline` | time in the queue counts toward the deadline |
| `test_cancel_while_queued`, `test_cancel_while_waiting_for_approval`, `test_cancel_between_steps_stops_new_steps` | cancellation in each state stops new steps |
| `test_cancel_during_step_discards_the_late_result` | a result arriving after cancellation is discarded |
| `test_publication_completed_before_cancel_is_not_rolled_back` | a started publication is not abandoned |
| `test_simultaneous_approval_and_cancel_leave_one_consistent_outcome` (both orders) | simultaneous events produce one consistent terminal state |
| `test_waiting_state_survives_worker_restart` | the wait state and `approval_id` survive a worker restart |
| `test_deadline_survives_worker_restart` | the deadline fires while no worker is running and is recorded after restart |
| `tests/test_event_ledger.py` | duplicate, stale, late and not-applicable handling |
| `test_cancel_endpoint_cancels_a_waiting_job` | cancellation through the HTTP API |

The full suite (168 test runs, including parametrized cases; see `docs/tests.md`) passes. The two worker-restart tests run against a local Temporal dev server because of the limitation described below.

## 6. Limitations

- Most Part 2 measurements come from the simulator; the real-model run has n = 3 per scenario and is meant to confirm behaviour with a live model, not to estimate percentiles.
- The agent's choice of the next action is a deterministic policy over the approval mode and draft metadata (the draft reaching the 1024-token limit requests review in `auto` mode); the LLM does not choose actions. On the real model the `auto` branch that requests approval was not triggered because drafts were about 350–400 tokens, so that branch is covered by the simulator only.
- A cancellation does not interrupt a running LLM or tool call; the stop time is bounded by the remainder of that call (about 3 s for the simulator and the real model here) and by the publication including its retries.
- Pauses shorter than a second are not precise on this server: a pause configured as 0.3 s lasted 0.98 s in the three histories inspected, and the race experiment shows the window closing between 0.5 and 0.9 s. The race rule does not depend on the pause length; only the position of the flip point does.
- After a short worker outage the resume time is about 7 s (Section 3.5); the sticky-queue explanation is supported by one workflow history in Part 1 (section 4) but was not checked for these runs.
- Temporal's time-skipping test server hung in about 3 % of runs of the worker-restart test (history ended at `UPDATE_COMPLETED` with no further command), while the same scenario ran 100 times on a real Temporal server without a single hang. The most plausible explanation is a limitation of the test server, which is why the two restart tests use the local dev server. This is an inference from the 0/100 versus about 3 % comparison, not a proven cause.
- Latencies are measured on a single laptop, with the client, API, worker and server on one machine, so network effects are absent; event latency is computed from the API receipt timestamp to the workflow time of the transition.
- Waiting jobs not occupying execution slots follows from the design (waiting happens inside the workflow, not in an activity); it is demonstrated under load in Part 3.

# Part 3. Backpressure and fair scheduling

All measurements in this part use the deterministic simulator for LLM and tool steps (configurable
latencies, seeds recorded); the publisher is the real test service. Real-model results are reported
separately in the Part 1 and Part 2 reports.

## 1. Summary

- The harness bounds accepted work and schedules steps fairly: a singleton dispatcher workflow grants
  execution slots at step boundaries, a deficit round robin (DRR) policy shares them between tenants in
  seconds of estimated work, and an admission gate rejects new jobs with HTTP 429 when the queue bound is reached.
- Compared with a shared FIFO queue on the same arrival streams (5 seeds, 16 slots, steady, burst at 2x
  capacity, recovery), FAIR lowered the p95 waiting time of the lightest tenant (`quiet-c`) from 43.3 s to
  9.3 s for short jobs (n = 89) and from 34.6 s to 10.9 s for long jobs (n = 44). Throughput was unchanged
  (170.0 +- 16.5 vs 166.8 +- 16.0 completed jobs per run).
- For the other two tenants the difference between the policies is smaller than the run-to-run spread. The
  heaviest tenant pays slightly (p95 +2 to +4 s) and receives somewhat more rejections.
- With deadlines halved, FIFO let 20 of 56 short `quiet-c` jobs expire; FAIR let none expire.
- Under saturation the granted work shares follow the intent: proportional to the number of jobs in the
  system for FIFO, equal within 0.3 points for FAIR with equal weights, and within 6.7 points of the
  configured weights 1:2:4.
- A hard kill of the worker with 26 requests queued and 4 steps running (3 runs, 8 s of downtime) lost no job:
  all 90 jobs finished, with no duplicate logical publication, no sample above the slot limit and no leaked slot.
  Finishing took 15.8 s longer than without the kill (62.4 s against 46.6 s).
- A per-tenant concurrency cap of 8 of 16 slots improved medians but not tail waits, and adds nothing on top
  of FAIR in this workload.

## 2. Design

### 2.1 Components

| Component | Role |
|---|---|
| `harness.scheduler.core` | Pure Python scheduler: no clocks, no randomness, `now` is passed in. FIFO and FAIR (DRR), per-tenant weights, priority with aging inside a tenant, global and per-tenant concurrency limits, admission bounds, leases, snapshot and restore. |
| `DispatcherWorkflow` | Singleton workflow (id `dispatcher`) that owns one `Scheduler`. Messages are Temporal signals: `request_slot`, `release_slot` from jobs, `slot_assigned` to jobs. Queries: `check_admission`, `get_stats`. |
| `JobWorkflow` (`scheduled=true`) | Requests a slot before every activity step and releases it afterwards, even on failure. A job that leaves the queue (deadline, cancel) sends the same release message. |
| Admission gate in the API | Decides from the dispatcher statistics that the API polls once per second, plus an optimistic count of jobs admitted since the last refresh. Falls back to a query when the statistics are older than 5 s. |
| Prometheus and Grafana | `harness_sched_*` gauges and counters, `harness_jobs_rejected_total`, provisioned dashboard "Harness: scheduler and backpressure". |

### 2.2 Scheduling rules

- Granularity: one slot per activity step; steps are not preempted. `reconcile_publication` takes no slot,
  because resolving an uncertain publication must not wait in the queue.
- A job waiting for approval holds no slot (it is between steps), so such jobs never occupy execution
  capacity; this is verified by an automated test.
- Limits: total concurrently executing steps and, optionally, steps per tenant.
- FAIR: DRR over backlogged tenants. A tenant's credit per visit is `quantum_s * weight` (5 s in the
  experiments); the cost of a step is its estimated duration in seconds, so a tenant's share is measured in
  work, not in number of steps. Inside a tenant, requests are ordered by effective priority (priority plus
  one level per 30 s of waiting) and then by arrival, which protects low-priority jobs from starvation.
- Leases: a granted slot is reclaimed if it is not released within `attempts x (start_to_close_timeout +
  max backoff) + 30 s` of the step (190 s, 550 s, 255 s for the three step kinds).
- Idempotency: enqueue is idempotent by request id, release and cancel are idempotent. A grant to a job
  that no longer exists is taken back immediately.
- The slot is held during activity retries, including the backoff pauses.

### 2.3 Admission and overload

The queue bound counts waiting step requests: 60 in total and 20 per tenant in the experiments. When a
bound is reached the API answers 429 with a `Retry-After` header, the reason (`queue_full` or `tenant_queue_full`) and `retry_after_s`
in the body, and creates no workflow; if the same idempotency key already exists, the existing job is
returned instead. If the dispatcher cannot be queried, the answer is 503 `scheduler unavailable` (also with
`Retry-After`). The bound is soft: steps of already
accepted jobs are never refused, so the queue can briefly exceed it, and the gate may be up to one polling
interval behind. Queue time counts against the job deadline, so under sustained overload the cost is
rejected requests (immediate, observable) and expired deadlines (bounded by the deadline), not unbounded
queue growth.

### 2.4 Persistence

Dispatcher state lives in the Temporal history of the dispatcher workflow. To keep the history bounded, the
dispatcher calls continue-as-new when the history reaches 5000 events, handing over a snapshot of the queue,
the active slots, the DRR credits and the counters (1 to 2 transitions per run in the experiments; an
automated test forces several and checks that no job is lost and the slot limit holds). Losing the dispatcher
workflow itself (terminate) loses its queue; waiting jobs then end at their deadlines.

## 3. Experimental setup

| Item | Value |
|---|---|
| Machine | Windows 11 (10.0.26300), 8 CPUs, no GPU, one worker process |
| Software | Python 3.13.14, temporalio 1.38.0, Temporal server 1.29.3, PostgreSQL 16, Prometheus v3.17.0, Grafana 13.4.0 |
| Slots | 16 concurrent steps |
| Tenants | `noisy` 60 %, `quiet-b` 25 %, `quiet-c` 15 % of arrivals |
| Classes | short (3 simulated steps of 1 s plus up to 0.2 s jitter, deadline 60 s), long (10 s plus up to 2 s, deadline 300 s); 70 % short, 30 % long |
| Phases | steady 60 s at 0.5x capacity, burst 40 s at 2x, recovery 120 s at 0.5x |
| Arrivals | Poisson, open loop, generated from a seed; FIFO and FAIR receive identical streams; no retry after a 429 |
| Admission | 60 queued requests in total, 20 per tenant |
| FAIR | quantum 5 s, equal weights unless stated, aging 30 s |
| Runs | seeds 101 to 105 (5 runs per policy), policy order alternated between seeds, a warm-up run discarded |

Capacity calibration: a closed loop with 48 jobs in the system, FIFO, no deadlines, over a 112.5 s window
completed 117 jobs, i.e. 1.04 jobs/s. That is 15.4 slot-seconds per job against 13.3 nominal, so each step
adds about 0.52 s of slot time (grant, activity hand-over, release). The load levels use this overhead
(estimated capacity 1.12 jobs/s).

At one quarter of the time scale (steps of 0.25 s and 2.5 s) throughput saturated at about 1.6 to 1.9 jobs/s,
about 7 steps per second, in both policies. This points to the dispatcher (a single workflow processing
signals one workflow task at a time) rather than the slots as the limit for very short steps. At full scale the
slots need about 4.2 steps/s, below that limit, and the measured capacity is slot-bound. The attribution to
the dispatcher is a hypothesis consistent with the data, not a direct measurement.

## 4. Results

### 4.1 FIFO against FAIR (5 runs per policy)

Outcomes per run, mean +- sd:

| Policy | Submitted | Accepted | Rejected | Succeeded | Expired | Done/s steady | Done/s burst | Done/s recovery |
|---|---|---|---|---|---|---|---|---|
| FIFO | 182.6 +- 24.5 | 170.0 +- 16.5 | 12.6 +- 8.9 | 170.0 +- 16.5 | 0 | 0.37 +- 0.08 | 0.75 +- 0.15 | 0.92 +- 0.13 |
| FAIR | 182.6 +- 24.5 | 167.2 +- 16.3 | 15.4 +- 8.5 | 166.8 +- 16.0 | 0.4 +- 0.9 | 0.37 +- 0.08 | 0.79 +- 0.12 | 0.87 +- 0.11 |

Waiting time for a slot, summed over all steps of a job, successful jobs, all runs pooled (seconds):

| Tenant | Class | n FIFO / FAIR | p50 FIFO / FAIR | p95 FIFO / FAIR | max FIFO / FAIR |
|---|---|---|---|---|---|
| noisy | short | 349 / 337 | 2.19 / 1.48 | 41.9 / 44.3 | 49.0 / 51.3 |
| noisy | long | 134 / 134 | 11.5 / 11.0 | 34.3 / 38.1 | 37.2 / 42.2 |
| quiet-b | short | 142 / 139 | 3.07 / 1.63 | 45.7 / 47.6 | 49.4 / 54.8 |
| quiet-b | long | 92 / 91 | 15.2 / 9.1 | 35.5 / 40.6 | 38.9 / 42.6 |
| quiet-c | short | 89 / 89 | 8.53 / 2.94 | 43.3 / 9.3 | 49.8 / 11.2 |
| quiet-c | long | 44 / 44 | 7.30 / 3.76 | 34.6 / 10.9 | 35.8 / 14.4 |

For `quiet-c` the per-run p95 is 34.1 +- 13.4 s (FIFO) against 7.5 +- 2.5 s (FAIR) for short jobs and
22.5 +- 13.3 against 7.8 +- 4.5 for long jobs, so the intervals do not overlap. For `noisy` and `quiet-b` the
differences in p95 (2 to 5 s) are smaller than the spread between runs and are not significant.

![p95 waiting time by tenant and class](figures/part3_seeds45_wait_p95.png)

![Queue length over time, FIFO and FAIR](figures/part3_seeds45_queue_over_time.png)

Rejections and expired deadlines, sum over 5 runs:

| Tenant | Submitted | Rejected FIFO / FAIR | Expired FIFO / FAIR |
|---|---|---|---|
| noisy | 542 | 59 / 71 | 0 / 0 |
| quiet-b | 238 | 4 / 6 | 0 / 2 |
| quiet-c | 133 | 0 / 0 | 0 / 0 |

All rejections had the reason `tenant_queue_full`: the per-tenant bound acts before the global one, so the
noisy tenant cannot fill the shared queue. The `queue_full` path is covered by unit tests but was not
reached in the recorded runs.

Queue behaviour (mean +- sd over runs): in the burst the maximum queue length is 39.2 +- 10.0 (FIFO) and
33.8 +- 7.8 (FAIR); in recovery the mean queue is 11.7 +- 7.5 and 9.1 +- 5.9. The oldest queued request
reached at most 15.9 s (FIFO) and 20.7 s (FAIR) in recovery: FAIR deliberately serves the heaviest tenant
later, and the age is bounded by the deadline, so there is no sign of starvation.

### 4.2 Work shares under saturation (closed loop, weights)

Every tenant always has jobs waiting (36, 18 and 12 jobs in the system for `noisy`, `quiet-b`, `quiet-c`),
FAIR with the weights shown; the window is 150 s minus a first quarter of warm-up. Granted share is the
share of estimated work that the dispatcher granted.

| Configuration | Tenant | Weight | Expected | Granted share |
|---|---|---|---|---|
| FIFO | noisy / quiet-b / quiet-c | 1 / 1 / 1 | 54.5 / 27.3 / 18.2 % (proportional to jobs in the system) | 57.3 / 24.2 / 18.5 % |
| FAIR, equal weights | noisy / quiet-b / quiet-c | 1 / 1 / 1 | 33.3 / 33.3 / 33.3 % | 33.2 / 33.7 / 33.2 % |
| FAIR, weighted | noisy / quiet-b / quiet-c | 1 / 2 / 4 | 14.3 / 28.6 / 57.1 % | 16.5 / 33.1 / 50.4 % |

The largest deviation is 3.1 points for FIFO, 0.3 for FAIR with equal weights and 6.7 for weights 1:2:4. The
deviation in the weighted run is probably because `quiet-c` has only 12 jobs in the system and spends about
0.5 s between steps, so it cannot always use its full share; the unused part went to the other tenants (a
max-min allocation). This explanation was not measured directly.

One effect belongs in the limitations: with weight 1, `noisy` received 16.5 % of the work but completed no
job in the 112 s window. Steps inside a tenant are served in order of request arrival, so its 36 jobs advance
together instead of finishing one after another.

### 4.3 Per-tenant concurrency cap (3 runs, same seeds)

Median / p95 of the waiting time, seconds:

| Tenant, class | FIFO | FIFO + cap 8 | FAIR | FAIR + cap 8 |
|---|---|---|---|---|
| quiet-c, short | 13.7 / 46.7 | 7.8 / 47.5 | 3.6 / 10.0 | 1.7 / 8.9 |
| quiet-c, long | 8.6 / 35.1 | 7.3 / 32.8 | 5.1 / 10.9 | 3.1 / 9.3 |
| quiet-b, short | 4.0 / 48.5 | 0.9 / 49.3 | 2.3 / 53.1 | 0.7 / 52.1 |
| noisy, short | 3.2 / 42.3 | 6.5 / 41.5 | 2.1 / 44.5 | 3.8 / 48.0 |
| noisy, long | 11.2 / 35.4 | 15.1 / 40.0 | 9.0 / 37.0 | 12.9 / 40.6 |

The cap (8 of 16 slots per tenant) improves medians but leaves the tail unchanged, because the remaining 8
slots are shared by the two quiet tenants whose combined demand during the burst is larger than that; the
policy, not the cap, gives each tenant a guarantee. The cap makes the noisy tenant wait longer (p50 +2 to +4 s)
and receive a few more rejections (36 against 29 for FIFO, 43 against 37 for FAIR out of 308), at no
measurable throughput cost (168.7 against 171.0 and 166.0 against 167.7 completed jobs per run). It remains
useful as a safety bound against one tenant occupying all slots with long steps.

### 4.4 Stricter deadlines (3 runs, deadlines 30 s and 150 s)

| | FIFO | FAIR |
|---|---|---|
| Expired jobs per run | 26.0 +- 22.7 | 17.7 +- 15.7 |
| Succeeded jobs per run | 147.0 +- 4.6 | 153.7 +- 4.2 |
| quiet-c, short, expired | 20 of 56 (35.7 %) | 0 of 56 |
| quiet-b, short, expired | 22 of 91 (24.2 %) | 20 of 92 (21.7 %) |
| noisy, short, expired | 36 of 205 (17.6 %) | 33 of 200 (16.5 %) |
| quiet-c, short, p95 wait including expired jobs | 27.6 s | 8.0 s |

The total difference is within the spread of runs; the effect on `quiet-c` (0 against 20) is clear. Waiting
statistics computed over successful jobs alone understate FIFO (p95 for `quiet-c` short jobs 23.1 s over
successful jobs, 27.6 s including expired ones). `quiet-c` suffers more under FIFO than `noisy` although waits
are equal in expectation; a plausible reason is that the per-tenant queue bound rejects noisy jobs exactly
when the queue is worst, while `quiet-c` jobs are always admitted.

### 4.5 Observability

The dashboard "Harness: scheduler and backpressure" shows, per tenant where applicable: queue length, age of the
oldest queued request, active steps (never above the limit of 16), the share of granted work, work and steps
granted per second, rejected create requests and lease expirations (0 in all runs).

![Queue length](figures/grafana-queue-length.png)
![Age of the oldest queued request](figures/grafana-oldest-age.png)
![Active steps](figures/grafana-active-steps.png)
![Share of granted work](figures/grafana-work-share.png)
![Rejected create requests](figures/grafana-rejections.png)

### 4.6 Worker restart with a non-empty queue (3 runs)

30 scheduled jobs per run from three tenants (steps of 1.5 s), 4 slots, FAIR. When all slots were busy and the
queue held at least 10 requests (26 requests and 4 active steps in every run), the worker process tree was
killed without cleanup, stayed down for 8 s and was started again. The control arm runs the same jobs without
the kill. Seeds 301 to 303, mean +- sd over runs.

| Metric | Control | Kill |
|---|---|---|
| Jobs succeeded | 90 of 90 | 90 of 90 |
| Logical publications | 90 | 90 |
| Duplicate logical publications | 0 | 0 |
| Interrupted attempts per run | 0.00 +- 0.00 | 3.00 +- 1.73 |
| Repeated tool calls per run | 0.00 +- 0.00 | 3.00 +- 1.73 |
| Repeated LLM calls and publish calls per run | 0 | 0 |
| Time to finish all jobs, s | 46.57 +- 0.57 | 62.40 +- 2.86 |
| First resumed attempt after the worker was ready, s | - | 3.26 +- 2.56 |
| First new slot grant after the worker was ready, s | - | 2.27 +- 3.93 |
| Samples above the slot limit (max active steps seen) | 0 (4) | 0 (4) |
| Lease expirations | 0 | 0 |
| Active and queued steps at the end | 0 and 0 | 0 and 0 |

The queue and the slots survived the loss of the worker: the dispatcher state is part of its workflow history
and was recovered by replay without any manual action. The interrupted attempts correspond to the repeated tool
calls (document retrieval in these runs): repeated computation, but no duplicate side effect. The extra 15.8 s
to finish include the 8 s of downtime; the remaining 7.8 s are the cost of recovery and are not decomposed in
these data (the 10 s sticky-queue timeout observed in Part 1, section 4, is a candidate contributor, not a measured one). Steps killed in flight hold their slots until their attempts fail (heartbeat timeout 15 s), and the
interrupted steps are executed again; both are plausible contributors, neither was measured separately. With
three runs the spread of the resume times is large (sd 2.6 and 3.9 s), so the means describe the order of
magnitude only.

## 5. Answers to the required questions (scheduling aspects)

**What ensures fairness, and what happens during sustained overload?** Fairness comes from DRR over tenants
with weights and costs measured in seconds of estimated work, aging inside a tenant, and optional per-tenant
concurrency limits. Under sustained overload the queue is bounded by admission: new jobs are rejected with
429, the queue time counts against the deadline, and the oldest queued request stays bounded by the
deadlines. The measured cost of the policy is a slightly longer tail and more rejections for the heaviest
tenant, with unchanged throughput.

**Which guarantees come from the infrastructure and which from application code?** Temporal provides durable
state for the dispatcher, delivery of signals between workflows into workflow histories and continue-as-new.
The application code provides the scheduling policy, leases, idempotent request and release handling,
admission, and the fallback when a granted job no longer exists. Signals are not treated as exactly-once; the
handlers are idempotent by request id.

**Where is the scheduling state stored, and what happens if the worker fails in the middle?** The queue, the
active slots and the DRR credits are in the history of the dispatcher workflow (Temporal, PostgreSQL), and
they are handed to a new run by continue-as-new. If the worker dies after the dispatcher changed its state but
before the next message was delivered, the workflow task is executed again by another worker and, because
workflow code is deterministic, produces the same commands from the history. Experiment 4.6 killed the
worker with 26 queued requests and 4 running steps and lost no job.

**Waiting time of short jobs.** Steps are scheduled at step boundaries and are not preempted, so a short job
can wait for a slot until a running long step finishes (about 10 to 12 s plus overhead). The p95 wait of
`quiet-c` under FAIR (9 to 11 s, maximum 14.4 s) is of that order, which is consistent with this limit.

## 6. Limitations

- The dispatcher is a single workflow. In a run at a quarter of the time scale it saturated at about 7 steps/s,
  so the design suits steps of about a second or longer; very short steps would need several dispatchers or
  batching.
- Each step adds about 0.5 s of slot overhead; the slot is also held during retries and backoff.
- Order inside a tenant follows arrival of step requests, so an oversubscribed tenant advances all its jobs
  together (see 4.2); ordering by job age would finish jobs one by one and is not implemented.
- The queue bound is soft and the admission gate can lag by one polling interval; open-loop clients do not
  retry after 429.
- Step costs are estimates taken from the simulated latency; shares are reported in estimated work. The
  work-share table by phase (burst window) is blurred by the multi-step job duration; the closed-loop
  experiment in 4.2 is the clean measure.
- Five runs per policy give a reliable result only for `quiet-c`; other differences are within the spread.
- The restart experiment (4.6) uses one downtime (8 s), one kill moment (queue full, all slots busy) and three runs.
  A downtime longer than the lease (190 s and more) and the loss of the dispatcher workflow itself (terminate)
  are not covered by an experiment; in the second case the queue is lost and waiting jobs end at their deadlines.
- One machine, one worker process, simulated LLM and tools.

## 7. Reproduction

```bash
export PYTHONPATH=src
pytest -q                                                    # unit and integration tests
python -m experiments.part3_load --calibrate                 # capacity and per-step overhead
python -m experiments.part3_load --overhead-s 0.5 --seeds 101,102,103   # FIFO vs FAIR (prefix part3_load)
python -m experiments.part3_load --overhead-s 0.5 --seeds 104,105 \
    --out part3_seeds45 --merge-with part3_load              # two more runs, 5 per policy
python -m experiments.part3_load --overhead-s 0.5 --seeds 101,102,103 --arms fifo+cap8,fair+cap8 \
    --out part3_cap --merge-with part3_load                  # per-tenant cap of 8 slots
python -m experiments.part3_load --overhead-s 0.5 --seeds 101,102,103 --deadline-scale 0.5 \
    --out part3_deadline                                     # deadlines 30 s and 150 s
python -m experiments.part3_load --shares                    # work shares and weights
python -m experiments.part3_restart                          # worker kill with a non-empty queue
```

Raw data (`*_jobs.csv`, `*_samples.csv`, `*_meta.json`) and the generated summaries (`*_summary.md`) are in
`experiments/results/`; all random seeds are recorded in the metadata files.

# Answers to the required questions

## Where is job state stored?

The state of a job (lifecycle state, results of completed steps, open `approval_id`, set of processed `event_id`s, cancel flag, deadline) lives in the Temporal event history of the job's workflow, which Temporal persists in PostgreSQL; after a worker loss it is rebuilt by replay. The `job_id` is derived from `tenant_id` and the idempotency key and is also the workflow id, which is what makes repeated creation idempotent (within the namespace retention period of 24 hours). The publication registry is a separate PostgreSQL table with a unique idempotency key (`{job_id}:publish`). The scheduler state (queue, active slots, DRR credits) lives in the history of the singleton dispatcher workflow. The per-attempt log (`activity_attempts`) and the metrics are observability data: they are not used for control decisions.

## What happens if a failure occurs between a state update and publication of the next event?

Temporal commits the result of a workflow task (new history events together with the activities and timers it schedules) as one unit. If the worker dies before that commit, the task times out and another worker replays the history and issues the same commands, so a state update that was not committed is recomputed and one that was committed is not lost; there is no window in which a step is recorded as done but the next step is never scheduled. Experiments: a kill between steps repeated no work (Part 1, section 4), a restart while waiting preserved the wait state, `approval_id` and deadline (Part 2, section 3.5), and a kill with 26 queued requests lost no job (Part 3, section 4.6).

Boundaries that are not covered by that commit and how they are handled:

- An external side effect and its acknowledgment (publication): the publication carries an idempotency key, and after exhausted retries the workflow looks the key up (reconciliation). Outcomes: found (`SUCCEEDED`), confirmed absent (`retries_exhausted`) or unknown (`publication_outcome_unknown`).
- An activity that was running when the worker died: it is retried after the heartbeat timeout (15 s for LLM steps) according to the retry policy; this repeats computation, not side effects.
- A client request whose acknowledgment is lost: job creation is idempotent by key; an event that timed out can be resent with the same `event_id` and is reported as `duplicate`.
- The attempt log write is best effort: a failed write is logged (`attempt_log_failed`) and does not fail the step.

## Which operations may be repeated, and how are the consequences of retries limited?

| Operation | May be repeated | Consequence and limit |
|---|---|---|
| LLM call | yes (retry, worker loss) | extra tokens and latency; bounded by attempts per step and by `max_llm_calls` and `max_total_tokens`; one physical call is not guaranteed |
| Tool call (document retrieval) | yes | extra latency; read-only |
| Publication request | yes (lost acknowledgment, retry, crash) | absorbed by the idempotency key; one logical publication per job |
| Event delivery | yes | deduplicated by `event_id`; duplicate, stale, late and not-applicable outcomes change nothing |
| Create request | yes | same tenant and key return the same job |
| Slot request and release (scheduler) | yes | idempotent by request id; leases reclaim slots that were never released |

Retries are bounded (maximum attempts, delays, timeouts per step); permanent errors are not retried; when attempts are exhausted the job reaches a terminal state with a reason. The exactly-once claim is limited to one boundary: the logical publication in the publisher service, which was demonstrated in 126 Part 1 runs (0 duplicates), in Part 2, and in the 90 jobs of the Part 3 restart experiment. No exactly-once claim is made for LLM or tool calls.

## How are races between cancellation, deadline expiry and completion resolved?

By the fixed priority `cancel > deadline > approval/rejection > step result`, evaluated at each decision point in the single-threaded workflow loop, with one exception: once the publication step has started it is completed (the job ends `SUCCEEDED` with `cancel_effect = ignored_publication_completed`) because the publication is idempotent and needs no compensation. The first terminal transition wins and terminal states never change; later events are answered `late`. Evidence: 160 race runs with all invariants satisfied (Part 2, section 3.4) and the tests listed in `docs/tests.md`.

## What ensures fairness, and what happens during sustained overload?

Fairness comes from a deficit round robin over tenants with weights and costs in seconds of estimated work, aging inside a tenant, and global and per-tenant concurrency limits, all in a dispatcher workflow that grants slots at step boundaries. Under sustained overload the admission gate rejects new jobs with HTTP 429 (`Retry-After`, reason `queue_full` or `tenant_queue_full`; 503 if the dispatcher cannot be queried), and queue time counts against the deadline, so the cost is rejected requests and expired deadlines, not unbounded queue growth. Compared with a shared FIFO on identical arrival streams, FAIR cut the p95 wait of the lightest tenant from 43.3 s to 9.3 s (short jobs, n = 89) at unchanged throughput; for the other tenants the differences are within the run-to-run spread (Part 3, section 4.1). Steps are not preempted, so a short job can wait for a running long step (about 10 to 12 s), which bounds what any policy can achieve for short jobs.

## Which guarantees come from the infrastructure, and which from application code?

| Provided by Temporal and PostgreSQL | Implemented in this repository |
|---|---|
| Durable event history, replay after worker loss, workflow task retry | Deterministic workflow code (checked by a replay test) |
| Durable server-side timers | Absolute deadline covering queue, steps and approval wait; check at step boundaries |
| Activity timeouts, heartbeats, retry policies with backoff | Choice of timeouts and attempts per step; transient and permanent error classes; reconciliation after exhausted publication retries |
| Updates with a synchronous acknowledgment, signals, queries | Event ledger: `event_id` deduplication, `approval_id` correlation, outcomes `applied`, `duplicate`, `stale`, `not_applicable`, `late` |
| Workflow id uniqueness | Job id derived from tenant and idempotency key |
| Continue-as-new | Dispatcher snapshot and restore across runs |
| Durable storage (PostgreSQL) | Idempotent publisher (unique key), state transition table, race rule, cancellation boundaries |
| No exactly-once for activities and no fairness between tenants | Admission control, DRR policy with weights and aging, leases, per-tenant limits, metrics and the Grafana dashboard |

# Reproduction

Prerequisites: `python -m venv .venv`, `pip install -r requirements.lock.txt`, `cp .env.example .env` (real-model runs need the VLLM_* settings: base URL, model name and token of an available vLLM server), `docker compose -f infra/docker-compose.yml up -d`. Experiment scripts start their own API, worker and publisher, so ports 8000, 8001 and 9100 must be free. The two worker-restart tests download a local Temporal dev server on first use.

```bash
export PYTHONPATH=src
pytest -q                                                    # 168 tests
# Part 1
python -m experiments.part1_ack_retries                      # lost ACK, retries, reconciliation
python -m experiments.part1_series --repeats 3               # 14 scenarios x 9 runs, about 1 h
python -m experiments.part1_random                           # random errors, 3 seeds x 20 jobs
python -m experiments.part1_real_kill                        # worker kill on the real LLM
# Part 2
python -m experiments.part2_events
python -m experiments.part2_cancel
python -m experiments.part2_race --n 50 --seed 7
python -m experiments.part2_restart --n 10
python -m experiments.part2_real --n 3
python -m experiments.part2_timeline JOB_ID                  # event history of a job
```

The Part 3 commands are listed in Part 3, section 7. The Grafana dashboard "Harness: scheduler and backpressure" is provisioned automatically (http://localhost:3000).

# Cross-cutting limitations

- All measurements come from one laptop with client, API, worker and Temporal server on the same machine; there are no network effects and one worker process.
- Failure scenarios and load runs use the simulator; real-model runs are small (n = 3 per scenario) and confirm behaviour rather than estimate distributions.
- Exactly-once is claimed only for the logical publication; LLM and tool calls may be repeated.
- Duplicate protection for job creation relies on Temporal workflow id uniqueness within the namespace retention period (24 hours).
- Recovery time after a worker loss is governed by Temporal timeouts (heartbeat timeout of 15 s for activities and a 10 s sticky-queue timeout for workflow tasks) which were left at their defaults.
- The dispatcher is a single workflow; its loss (terminate) loses the queue, and waiting jobs then end at their deadlines. Details are in the limitations of Parts 2 and 3.
