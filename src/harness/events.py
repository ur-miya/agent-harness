from dataclasses import dataclass

from harness.models import TERMINAL_STATES, EventOutcome, EventType, JobState


@dataclass
class EventAck:
    event_id: str
    outcome: str
    state: str
    detail: str = ""
    original_outcome: str = ""


class EventLedger:
    def __init__(self, job_id: str) -> None:
        self.job_id = job_id
        self.counts: dict[str, int] = {o.value: 0 for o in EventOutcome}
        self.cancel_requested = False
        self.cancel_reason = ""
        self.cancel_received_at = ""
        self.active_approval_id: str | None = None
        self.decision: dict | None = None
        self._seen: dict[str, str] = {}
        self._opened: set[str] = set()
        self._approvals_opened = 0

    def open_approval(self) -> str:
        self._approvals_opened += 1
        self.active_approval_id = f"{self.job_id}:appr:{self._approvals_opened}"
        self._opened.add(self.active_approval_id)
        self.decision = None
        return self.active_approval_id

    def close_approval(self) -> None:
        self.active_approval_id = None
        self.decision = None

    def handle(self, event_id: str, event_type: str, payload: dict, state: JobState,
               received_at: str = "") -> EventAck:
        if event_id in self._seen:
            return self._ack(event_id, EventOutcome.DUPLICATE, state,
                             "event_id already processed", self._seen[event_id])
        outcome, detail = self._classify(EventType(event_type), payload, state, received_at)
        self._seen[event_id] = outcome.value
        return self._ack(event_id, outcome, state, detail)

    def _ack(self, event_id, outcome, state, detail="", original="") -> EventAck:
        self.counts[outcome.value] += 1
        return EventAck(event_id, outcome.value, state.value, detail, original)

    def _classify(self, etype: EventType, payload: dict, state: JobState, received_at: str = ""):
        if state in TERMINAL_STATES:
            return EventOutcome.LATE, f"job is already {state.value}"
        if etype is EventType.CANCEL:
            if self.cancel_requested:
                return EventOutcome.NOT_APPLICABLE, "cancel already requested"
            self.cancel_requested = True
            self.cancel_reason = payload.get("reason", "")
            self.cancel_received_at = received_at
            return EventOutcome.APPLIED, ""
        if self.cancel_requested:
            return EventOutcome.LATE, "cancel already requested"
        approval_id = payload.get("approval_id")
        if approval_id in self._opened and approval_id != self.active_approval_id:
            return EventOutcome.STALE, "approval request is closed"
        if state is not JobState.WAITING_EVENT or self.active_approval_id is None:
            return EventOutcome.NOT_APPLICABLE, "no approval request is pending"
        if approval_id != self.active_approval_id:
            return EventOutcome.STALE, "approval_id does not match the active request"
        if self.decision is not None:
            return EventOutcome.STALE, "approval request already decided"
        self.decision = {"decision": payload["decision"], "comment": payload.get("comment", ""),
                         "received_at": received_at}
        return EventOutcome.APPLIED, ""