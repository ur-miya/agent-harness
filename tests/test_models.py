import json
from typing import get_args

import pytest
from pydantic import ValidationError

from harness.models import JobState, TERMINAL_STATES, can_transition, ALLOWED_TRANSITIONS
from harness.models import AgentAction, FailureReason
from harness.models import Event, EventOutcome, EventType

def test_terminal_states_have_no_outgoing_transitions():
    for s in TERMINAL_STATES:
        assert ALLOWED_TRANSITIONS[s] == frozenset()

def test_key_transitions():
    assert can_transition(JobState.QUEUED, JobState.RUNNING)
    assert can_transition(JobState.WAITING_EVENT, JobState.RUNNING)
    assert not can_transition(JobState.SUCCEEDED, JobState.CANCELLED)
    assert not can_transition(JobState.QUEUED, JobState.WAITING_EVENT)

def test_agent_actions_and_failure_reasons():
    assert set(get_args(AgentAction)) == {"call_tool", "request_approval", "finish"}
    assert FailureReason.STEP_LIMIT.value == "step_limit_exceeded"

def make_event(**overrides):
    data = {"event_id": "e1", "job_id": "j1", "type": "cancel", "payload": {}}
    data.update(overrides)
    return Event(**data)


def test_cancel_event_valid_without_reason():
    e = make_event()
    assert e.type is EventType.CANCEL and e.payload == {}


def test_cancel_event_valid_with_reason():
    assert make_event(payload={"reason": "user request"}).payload["reason"] == "user request"


def test_approval_event_valid():
    e = make_event(type="approval_decision",
                   payload={"approval_id": "a1", "decision": "approve"})
    assert e.type is EventType.APPROVAL_DECISION


@pytest.mark.parametrize("payload", [
    {},
    {"approval_id": "a1"},
    {"decision": "approve"},
    {"approval_id": "a1", "decision": "maybe"},
])
def test_approval_event_invalid_payload_rejected(payload):
    with pytest.raises(ValidationError):
        make_event(type="approval_decision", payload=payload)


@pytest.mark.parametrize("field", ["event_id", "job_id"])
def test_empty_identifiers_rejected(field):
    with pytest.raises(ValidationError):
        make_event(**{field: ""})


def test_unknown_event_type_rejected():
    with pytest.raises(ValidationError):
        make_event(type="pause")


def test_event_json_keeps_wire_format():
    e = make_event(type="approval_decision",
                   payload={"approval_id": "a1", "decision": "reject", "comment": "shorten"})
    data = json.loads(e.model_dump_json())
    assert data["type"] == "approval_decision"
    assert Event(**data) == e


def test_event_outcome_values_match_docs():
    assert {o.value for o in EventOutcome} == {
        "applied", "duplicate", "stale", "not_applicable", "late"}

def test_revision_limit_failure_reason():
    assert FailureReason.REVISION_LIMIT.value == "revision_limit_exceeded"

def test_deadline_exceeded_reason():
    assert FailureReason.DEADLINE_EXCEEDED.value == "deadline_exceeded"

def test_cancel_requested_reason():
    assert FailureReason.CANCEL_REQUESTED.value == "cancel_requested"