# State model and event format

## Job fields
| Field | Type | Notes |
|---|---|---|
| job_id | string | Server-assigned, unique |
| tenant_id | string | Owner of the job |
| idempotency_key | string | Unique per tenant; repeat create returns the same job |
| created_at | timestamp | Set at admission |
| deadline_at | timestamp | created_at + deadline_seconds; covers queue time and waiting for approval |
| priority | int 0..2 | Default 1; used only with aging (starvation protection) |
| limits | object | max_steps, max_llm_calls, max_total_tokens (documented defaults below) |
| scheduled | bool | Default false; true: every step takes an execution slot from the dispatcher (see Scheduling) |

## States
QUEUED, RUNNING, WAITING_EVENT (non-terminal);
SUCCEEDED, FAILED, CANCELLED, TIMED_OUT (terminal).

## Allowed transitions
| From | To | Trigger |
|---|---|---|
| QUEUED | RUNNING | Scheduler grants an execution slot (scheduled jobs: the first slot from the dispatcher; other jobs start at once unless `hold_in_queue`) |
| QUEUED | CANCELLED | Cancel request |
| QUEUED | TIMED_OUT | Deadline passes while queued |
| RUNNING | WAITING_EVENT | Agent decides to request approval |
| RUNNING | SUCCEEDED | Final report published |
| RUNNING | FAILED | Permanent error, retries exhausted, limits exceeded, or publication outcome unknown (see below) |
| RUNNING | CANCELLED | Cancel request, applied at step boundary |
| RUNNING | TIMED_OUT | Deadline passes |
| WAITING_EVENT | RUNNING | Approval granted (decision=approve), or rejected -> revise step |
| WAITING_EVENT | CANCELLED | Cancel request |
| WAITING_EVENT | TIMED_OUT | Deadline passes |
Terminal states never change. Any other transition is invalid and is counted.

## Agent decision

The decision is made by a deterministic function of the job's `approval_mode` and the metadata
of the generated draft; it does not call the LLM and costs no tokens.

| approval_mode | Behaviour |
|---|---|
| never (default) | Always `finish`. |
| always | Always `request_approval` after every draft, including revisions. |
| auto | `request_approval` if the draft looks truncated (`finish_reason == "length"` or `completion_tokens` reached the draft token limit), otherwise `finish`. |

An unknown `approval_mode` is rejected by the API (HTTP 422). If it still reaches the workflow,
the job fails with `invalid_agent_action`.

| Action | Meaning | Effect |
|---|---|---|
| call_tool | Fetch or process more documents | Run a tool step, then decide again |
| request_approval | Ask a human to review the draft | State becomes WAITING_EVENT with a new approval_id |
| finish | The draft is accepted, publish the report | Run the publish step, then SUCCEEDED |

The decision function is deterministic (rule-based); see D3. An invalid or missing action is a
permanent error for that step (no retry) and the job moves to FAILED with reason `invalid_agent_action`.
Resource bounds: every executed step counts against `max_steps`; every LLM call counts against
`max_llm_calls` and its tokens against `max_total_tokens`. Exceeding any bound moves the job to
FAILED with reason `step_limit_exceeded`, `llm_call_limit_exceeded` or `token_budget_exceeded`.

## Failure reasons
| Reason | Cause |
|---|---|
| permanent_error | A non-retryable error; no retries were made |
| retries_exhausted | An activity used all attempts; for publication, reconciliation confirmed that nothing was committed |
| publication_outcome_unknown | Publication retries are exhausted and the reconciliation lookup also failed, so it is unknown whether the report was published |
| invalid_agent_action | The agent returned an invalid or missing action |
| step_limit_exceeded, llm_call_limit_exceeded, token_budget_exceeded | A resource bound was exceeded |
| revision_limit_exceeded | The reviewer rejected the draft more times than max_revisions allows |
| dispatcher_unavailable | A scheduled job could not send a slot request to the dispatcher |
| deadline_exceeded | The deadline passed; used as the reason of the TIMED_OUT state (not FAILED) |
| cancel_requested | reason of the CANCELLED state |


## Publication reconciliation
If publish_report exhausts its attempts, the workflow looks the publication up by idempotency key
(reconcile_publication). Found: the job is SUCCEEDED and JobResult.reconciled is true.
Not found: the absence is confirmed and the job is FAILED with `retries_exhausted`.
Lookup unavailable: the job is FAILED with `publication_outcome_unknown`, because the effect may
or may not exist.

## Revision loop

When approval is rejected (`decision=reject`), the job goes back to RUNNING and the agent
produces a new draft taking the reviewer comment into account. Each revision counts as a step
and an LLM call, so the loop is bounded by the limits above. A new approval request gets a new
`approval_id`; a decision for a previous `approval_id` is handled as a stale event.
The number of revisions is bounded by max_revisions (default 2) in addition to the step and LLM-call limits.

## Persistence
Workflow state and step results live in Temporal event history (PostgreSQL).
Publications are stored in the publisher service table keyed by idempotency key.
A publication can be looked up by its idempotency key (GET /publications/by-key/{idempotency_key}); this is the source of truth for reconciliation.
hold_in_queue keeps the job in QUEUED until the grant_slot signal.
The scheduling state (queue, active slots, fairness credits) lives in the history of the dispatcher workflow (see Scheduling).

## Event format
{ "event_id": "string, unique per event", "job_id": "...",
  "type": "approval_decision | cancel", "created_at": "optional, informational",
  "payload": { ... } }

approval_decision payload: { "approval_id", "decision": "approve | reject", "comment" }
cancel payload: { "reason" }

The API records its own receive time (received_at); latency metrics use it, not created_at.

## Event outcomes
Every event gets exactly one outcome, returned to the sender:
| Outcome | When | Effect |
|---|---|---|
| applied | The event is valid in the current state | State changes or the decision is recorded |
| duplicate | event_id was already processed | None; the original outcome is returned |
| stale | approval_id belongs to a closed request, is unknown, or the active request already has a decision | None |
| not_applicable | Job is non-terminal and no approval request is pending, or a second cancel arrives | None |
| late | Job is already terminal, or a cancel was already requested | None; terminal state never changes |

HTTP mapping: `POST /jobs/{id}/events` and `POST /jobs/{id}/cancel` answer 200 with the outcome
(`applied`, `duplicate`, `stale`, `not_applicable`, `late`). If the workflow has already finished,
Temporal rejects the Update; the API detects this by describing the workflow and answers 409 with
outcome `late`. 404: unknown job. 422: invalid event or job_id mismatch. 503: the worker is
unavailable and the Update did not complete within `EVENT_RPC_TIMEOUT_S` (default 10 s); the client
should retry with the same `event_id`, which is safe because events are deduplicated.
The cancel endpoint uses the deterministic event_id `cancel:{job_id}`.

Events rejected by schema validation (HTTP 422) are counted as invalid at the API.
An event for a finished workflow is answered with HTTP 409 and counted as late at the API.

## Race resolution rule
1. At decision points (before starting a step, when leaving a wait) the workflow applies the
   priority: cancel > deadline > approval decision > step result.
2. Exception: if publish_report has already succeeded, the job is SUCCEEDED and a later
   cancel or deadline is recorded as late. The publication is idempotent and is not rolled back.
3. After the first terminal transition, every other event is counted as late and has no effect.

## Cancellation boundaries
A cancel event is accepted in QUEUED, RUNNING and WAITING_EVENT and sets a flag; the workflow
acts on it at decision points (priority: cancel > deadline > approval > step result).
- Queued: the wait for an execution slot ends immediately; the job is CANCELLED.
- Waiting: the wait ends immediately; the job is CANCELLED; any later decision for that request is answered `late`.
- Running: no new step is started after the cancel is observed. A running step is not interrupted;
  its result is counted in `late_results_discarded` and ignored, and the job becomes CANCELLED at
  the next boundary. Pauses between steps are woken early by the cancel.
- publish_report is never abandoned because its side effect may already exist. If it succeeds,
  the job is SUCCEEDED and `cancel_effect = ignored_publication_completed`. A completed publication
  is not rolled back: it is idempotent, so no compensation is needed.
- If a cancel was requested and a step fails or the deadline passes at the same time, the job is
  reported as CANCELLED (reason `cancel_requested`), except for `publication_outcome_unknown`,
  which is kept because the side effect may exist.
- Time until processing actually stops = receipt of the cancel to the CANCELLED transition
  (`event_latencies`, event `cancel`); it is bounded by the duration of the running step.

## Defaults
priority=1, deadline_seconds=900, max_steps=8, max_llm_calls=4, max_total_tokens=20000,
max_revisions=2

## Deadline enforcement
`deadline_at = created_at + deadline_seconds` covers queue time, running steps and waiting for approval.
- While queued or waiting for approval, one durable timer (`wait_condition` with a timeout equal to the
  remaining time) covers both the event and the deadline.
- The deadline is checked before every step except `reconcile_publication`, and when leaving a wait.
- A running step is not interrupted. The job becomes TIMED_OUT at the next boundary, so the overshoot
  is bounded by the duration of that step; it is reported as `deadline_overshoot_s`.
- A publication that has already started wins over the deadline (the deadline is only checked before a step starts). Reconciliation of an uncertain publication is never blocked by the deadline.
- If the deadline and an approval are ready in the same workflow task, the deadline wins.

## Scheduling (Part 3)
Jobs with `params.scheduled = true` take an execution slot from the dispatcher (a singleton workflow with
the id `dispatcher`) for every step except `reconcile_publication`. No state is added; the rules below
apply to the states above.
- A job stays QUEUED until the dispatcher grants its first slot, then becomes RUNNING. Between steps it
  stays RUNNING while it waits for the next slot, and the time spent waiting is reported in `slot_waits`.
- The slot is requested before a step and released after it, including all retries of the step. WAITING_EVENT
  holds no slot, so a job that waits for approval never occupies execution capacity.
- A cancel or a deadline that arrives while a job waits for a slot ends the wait immediately; the request
  leaves the queue and the usual priority applies (cancel > deadline > approval > step result).
- A slot that is never released (for example, the job workflow is terminated) is reclaimed when its lease
  expires; the lease is derived from the timeouts and attempts of the step.
- Admission is checked before the job is created. If the queue bound is reached, the API answers 429 and
  no job exists, so there is no state to report; if the dispatcher cannot be queried the answer is 503, also
  without a job. A job that cannot send its slot request to the dispatcher fails with
  `dispatcher_unavailable`.
- Dispatcher state (queue, active slots, fairness credits) is part of the history of the dispatcher workflow
  and is handed over by continue-as-new. It survives worker restarts; terminating the dispatcher workflow
  loses the queue, and the waiting jobs end at their deadlines.
