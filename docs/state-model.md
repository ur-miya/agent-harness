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
| stale | approval_id differs from the active request | None |
| not_applicable | Job is non-terminal but no approval request is pending | None |
| late | Job is already terminal | None; terminal state never changes |

Events rejected by schema validation (HTTP 422) are counted as invalid at the API.
An event for a finished workflow is answered with HTTP 409 and counted as late at the API.

## Race resolution rule
1. At decision points (before starting a step, when leaving a wait) the workflow applies the
   priority: cancel > deadline > approval decision > step result.
2. Exception: if publish_report has already succeeded, the job is SUCCEEDED and a later
   cancel or deadline is recorded as late. The publication is idempotent and is not rolled back.
3. After the first terminal transition, every other event is counted as late and has no effect.

## Cancellation boundaries
- Queued: removed immediately.
- Running: no new step is started after the cancel is observed. A running step is not interrupted;
  its result is discarded and the job becomes CANCELLED. The exception is publish_report: it is
  never abandoned, because its side effect may already exist. The workflow waits for its outcome
  (bounded by the activity timeout and retry policy). If it succeeded, the job is SUCCEEDED and
  the cancel is recorded as late; otherwise the job is CANCELLED.
- Waiting: the wait ends immediately.
- Completed side effects: a publication that is already registered is not rolled back (no
  compensation is needed because publication is idempotent and harmless). The job is SUCCEEDED
  regardless of when the cancel arrived.

## Defaults
priority=1, deadline_seconds=900, max_steps=8, max_llm_calls=4, max_total_tokens=20000.