from __future__ import annotations
from datetime import datetime
from enum import Enum
from typing import Any, Literal
from pydantic import BaseModel, Field, model_validator

class JobState(str, Enum):
    QUEUED = "QUEUED"
    RUNNING = "RUNNING"
    WAITING_EVENT = "WAITING_EVENT"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"
    TIMED_OUT = "TIMED_OUT"

TERMINAL_STATES = frozenset(
    {JobState.SUCCEEDED, JobState.FAILED, JobState.CANCELLED, JobState.TIMED_OUT}
)

ALLOWED_TRANSITIONS: dict[JobState, frozenset[JobState]] = {
    JobState.QUEUED: frozenset({JobState.RUNNING, JobState.CANCELLED, JobState.TIMED_OUT}),
    JobState.RUNNING: frozenset({
        JobState.WAITING_EVENT, JobState.SUCCEEDED, JobState.FAILED,
        JobState.CANCELLED, JobState.TIMED_OUT,
    }),
    JobState.WAITING_EVENT: frozenset({JobState.RUNNING, JobState.CANCELLED, JobState.TIMED_OUT}),
    JobState.SUCCEEDED: frozenset(),
    JobState.FAILED: frozenset(),
    JobState.CANCELLED: frozenset(),
    JobState.TIMED_OUT: frozenset(),
}

def can_transition(src: JobState, dst: JobState) -> bool:
    return dst in ALLOWED_TRANSITIONS[src]

class JobLimits(BaseModel):
    max_steps: int = Field(8, ge=1)
    max_llm_calls: int = Field(4, ge=1)
    max_total_tokens: int = Field(20000, ge=1)
    max_revisions: int = Field(2, ge=0)

class JobCreate(BaseModel):
    tenant_id: str
    idempotency_key: str
    priority: int = Field(1, ge=0, le=2)
    deadline_seconds: int = Field(900, ge=1)
    limits: JobLimits = JobLimits()
    params: dict[str, Any] = {}

class ApprovalPayload(BaseModel):
    approval_id: str
    decision: Literal["approve", "reject"]
    comment: str = ""

class EventType(str, Enum):
    APPROVAL_DECISION = "approval_decision"
    CANCEL = "cancel"

class EventOutcome(str, Enum):
    APPLIED = "applied"                  # changed state or recorded the decision
    DUPLICATE = "duplicate"              # event_id already processed; no effect
    STALE = "stale"                      # approval_id does not match the active request
    NOT_APPLICABLE = "not_applicable"    # non-terminal state without a pending request
    LATE = "late"                        # job already terminal; no effect

class CancelPayload(BaseModel):
    reason: str = ""

class Event(BaseModel):
    event_id: str = Field(min_length=1, max_length=128)
    job_id: str = Field(min_length=1)
    type: EventType
    created_at: datetime | None = None   # client-supplied, informational only
    payload: dict[str, Any] = {}

    @model_validator(mode="after")
    def _validate_payload(self) -> "Event":
        model = ApprovalPayload if self.type is EventType.APPROVAL_DECISION else CancelPayload
        model.model_validate(self.payload)
        return self

AgentAction = Literal["call_tool", "request_approval", "finish"]

class FailureReason(str, Enum):
    INVALID_AGENT_ACTION = "invalid_agent_action"
    STEP_LIMIT = "step_limit_exceeded"
    LLM_CALL_LIMIT = "llm_call_limit_exceeded"
    TOKEN_BUDGET = "token_budget_exceeded"
    REVISION_LIMIT = "revision_limit_exceeded"
    DEADLINE_EXCEEDED = "deadline_exceeded"   # reason of the TIMED_OUT state
    CANCEL_REQUESTED = "cancel_requested"   # reason of the CANCELLED state
    RETRIES_EXHAUSTED = "retries_exhausted"
    PERMANENT_ERROR = "permanent_error"
    PUBLICATION_UNKNOWN = "publication_outcome_unknown"
    DISPATCHER_UNAVAILABLE = "dispatcher_unavailable"