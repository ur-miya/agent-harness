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

## States
QUEUED, RUNNING, WAITING_EVENT (non-terminal);
SUCCEEDED, FAILED, CANCELLED, TIMED_OUT (terminal).

## Allowed transitions
| From | To | Trigger |
|---|---|---|
| QUEUED | RUNNING | Scheduler grants an execution slot |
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

After the extraction step and after each draft, the agent returns exactly one action.
The workflow executes it; the agent never changes state directly.

| Action | Meaning | Effect |
|---|---|---|
| call_tool | Fetch or process more documents | Run a tool step, then decide again |
| request_approval | Ask a human to review the draft | State becomes WAITING_EVENT with a new approval_id |
| finish | The draft is accepted, publish the report | Run the publish step, then SUCCEEDED |

The action is parsed from structured LLM output. An invalid or missing action is a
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

## Persistence
Workflow state and step results live in Temporal event history (PostgreSQL).
Publications are stored in the publisher service table keyed by idempotency key.
A publication can be looked up by its idempotency key (GET /publications/by-key/{idempotency_key}); this is the source of truth for reconciliation.

## Event format
{ "event_id": "uuid", "job_id": "...", "type": "approval_decision | cancel",
  "created_at": "...", "payload": { ... } }

approval_decision payload: { "approval_id": "...", "decision": "approve | reject", "comment": "..." }

## Processing rules
1. Events are deduplicated by event_id (the set of processed ids is part of workflow state).
2. An approval whose approval_id does not match the active request is rejected as stale.
3. Events in a state where they are not applicable (for example an approval
   in a terminal state) are recorded as late and do not change the state.
4. Every ignored, duplicate, late or invalid event increments a counter.

## Race resolution rule
All signals, timers and step results are processed one at a time by the single workflow
function, in the order they appear in the workflow history. The first event that produces a
terminal transition wins. Everything after it is recorded as late and has no effect.

## Cancellation boundaries
- Queued: removed immediately.
- Running: no new step is started; the running step is not interrupted, its late result is discarded.
- Waiting: the wait ends immediately.
- A publication that was already registered is not rolled back (no compensation); in that case the job is SUCCEEDED because completion came first in the history.

## Defaults
priority=1, deadline_seconds=900, max_steps=8, max_llm_calls=4, max_total_tokens=20000.