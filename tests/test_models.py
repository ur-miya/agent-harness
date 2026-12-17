from harness.models import JobState, TERMINAL_STATES, can_transition, ALLOWED_TRANSITIONS
from harness.models import AgentAction, FailureReason
from typing import get_args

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