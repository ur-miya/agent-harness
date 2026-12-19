import pytest

from harness.events import EventLedger
from harness.models import JobState

W, R = JobState.WAITING_EVENT, JobState.RUNNING


def approve(ledger, event_id="e1", decision="approve", approval_id=None):
    return ledger.handle(event_id, "approval_decision",
                         {"approval_id": approval_id or ledger.active_approval_id,
                          "decision": decision}, W)


def test_matching_approval_is_applied():
    ledger = EventLedger("j1")
    ledger.open_approval()
    ack = approve(ledger)
    assert ack.outcome == "applied" and ledger.decision["decision"] == "approve"


def test_duplicate_event_has_no_effect_and_reports_original():
    ledger = EventLedger("j1")
    ledger.open_approval()
    approve(ledger, "e1", "approve")
    ack = approve(ledger, "e1", "reject")
    assert ack.outcome == "duplicate" and ack.original_outcome == "applied"
    assert ledger.decision["decision"] == "approve"


def test_redelivered_late_event_counts_as_duplicate_not_late_again():
    ledger = EventLedger("j1")
    first = ledger.handle("e1", "cancel", {}, JobState.CANCELLED)
    second = ledger.handle("e1", "cancel", {}, JobState.CANCELLED)
    assert (first.outcome, second.outcome) == ("late", "duplicate")
    assert ledger.counts["late"] == 1 and ledger.counts["duplicate"] == 1


def test_unknown_approval_id_is_stale():
    ledger = EventLedger("j1")
    ledger.open_approval()
    assert approve(ledger, approval_id="other").outcome == "stale"


def test_decision_for_closed_request_is_stale():
    ledger = EventLedger("j1")
    old = ledger.open_approval()
    approve(ledger, "e1", "reject")
    ledger.close_approval()
    new = ledger.open_approval()
    assert new != old and new.endswith(":appr:2")
    assert approve(ledger, "e2", approval_id=old).outcome == "stale"
    assert approve(ledger, "e3", approval_id=new).outcome == "applied"


def test_second_decision_for_same_request_is_stale():
    ledger = EventLedger("j1")
    ledger.open_approval()
    approve(ledger, "e1", "approve")
    assert approve(ledger, "e2", "reject").outcome == "stale"
    assert ledger.decision["decision"] == "approve"


def test_approval_without_pending_request_is_not_applicable():
    ledger = EventLedger("j1")
    ack = ledger.handle("e1", "approval_decision",
                        {"approval_id": "x", "decision": "approve"}, R)
    assert ack.outcome == "not_applicable"


def test_approval_after_terminal_state_is_late():
    ledger = EventLedger("j1")
    ack = ledger.handle("e1", "approval_decision",
                        {"approval_id": "x", "decision": "approve"}, JobState.TIMED_OUT)
    assert ack.outcome == "late"


@pytest.mark.parametrize("state", [JobState.QUEUED, JobState.RUNNING, JobState.WAITING_EVENT])
def test_cancel_is_applied_in_every_non_terminal_state(state):
    ledger = EventLedger("j1")
    ack = ledger.handle("e1", "cancel", {"reason": "user"}, state)
    assert ack.outcome == "applied"
    assert ledger.cancel_requested and ledger.cancel_reason == "user"


def test_second_cancel_is_not_applicable():
    ledger = EventLedger("j1")
    ledger.handle("e1", "cancel", {}, R)
    assert ledger.handle("e2", "cancel", {}, R).outcome == "not_applicable"


def test_cancel_on_terminal_job_is_late_and_does_not_set_flag():
    ledger = EventLedger("j1")
    assert ledger.handle("e1", "cancel", {}, JobState.SUCCEEDED).outcome == "late"
    assert not ledger.cancel_requested


def test_approval_after_cancel_requested_is_late():
    ledger = EventLedger("j1")
    ledger.open_approval()
    ledger.handle("e1", "cancel", {}, W)
    assert approve(ledger, "e2").outcome == "late"
    assert ledger.decision is None


def test_counts_cover_every_event_once():
    ledger = EventLedger("j1")
    ledger.open_approval()
    approve(ledger, "e1")
    approve(ledger, "e1")
    approve(ledger, "e2")
    assert ledger.counts["applied"] == 1
    assert ledger.counts["duplicate"] == 1
    assert ledger.counts["stale"] == 1
    assert sum(ledger.counts.values()) == 3

def test_decision_keeps_received_at():
    ledger = EventLedger("j1")
    ledger.open_approval()
    ledger.handle("e1", "approval_decision",
                  {"approval_id": ledger.active_approval_id, "decision": "approve"},
                  W, "2026-12-19T17:00:00+00:00")
    assert ledger.decision["received_at"] == "2026-12-19T17:00:00+00:00"


def test_cancel_keeps_received_at():
    ledger = EventLedger("j1")
    ledger.handle("e1", "cancel", {}, R, "2026-12-19T17:00:00+00:00")
    assert ledger.cancel_received_at == "2026-12-19T17:00:00+00:00"