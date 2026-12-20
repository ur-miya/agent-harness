import asyncio
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone

from temporalio import workflow
from temporalio.exceptions import ActivityError, ApplicationError

with workflow.unsafe.imports_passed_through():
    from harness.activities.policies import ACTIVITY_OPTIONS
    from harness.activities.steps import (
        StepInput, extract_info, fetch_documents, generate_draft, publish_report,
        reconcile_publication,
    )
    from harness.agent_policy import decide_after_draft
    from harness.events import EventAck, EventLedger
    from harness.models import EventType, FailureReason, JobState, can_transition
    from harness.scheduler.dispatcher import DISPATCHER_ID, SlotRequest

DEFAULT_LIMITS = {"max_steps": 8, "max_llm_calls": 4, "max_total_tokens": 20000,
                  "max_revisions": 2}

# Estimated step durations (seconds), used as the scheduling cost when the job does not declare one.
DEFAULT_STEP_COST_S = {"fetch_documents": 1.0, "extract_info": 4.0, "generate_draft": 5.0,
                       "publish_report": 0.1}


@dataclass
class JobInput:
    job_id: str
    tenant_id: str
    mode: str = "sim"
    sim: dict = field(default_factory=dict)
    limits: dict = field(default_factory=dict)
    priority: int = 1
    deadline_at: str = ""
    approval_mode: str = "never"
    hold_in_queue: bool = False
    scheduled: bool = False        # True: every step takes an execution slot from the dispatcher


@dataclass
class JobResult:
    job_id: str
    state: str
    reason: str = ""
    detail: str = ""
    publication_id: str = ""
    report: str = ""
    steps: int = 0
    llm_calls: int = 0
    total_tokens: int = 0
    actions: list[str] = field(default_factory=list)
    reconciled: bool = False
    revisions: int = 0
    event_counts: dict[str, int] = field(default_factory=dict)
    event_latencies: list[dict] = field(default_factory=list)
    deadline_overshoot_s: float = 0.0
    cancel_effect: str = ""
    late_results_discarded: int = 0
    slot_wait_s: float = 0.0                              # total time spent waiting for slots
    slot_waits: list[float] = field(default_factory=list)  # per step, in order


@dataclass
class EventIn:
    event_id: str
    type: str
    payload: dict = field(default_factory=dict)
    received_at: str = ""


def _parse_ts(value: str) -> datetime:
    ts = datetime.fromisoformat(value)
    return ts if ts.tzinfo else ts.replace(tzinfo=timezone.utc)


def _step_cost_s(inp: JobInput, name: str) -> float:
    """Estimated slot time of a step: the simulated latency, or a default per step."""
    if name == "publish_report":       # the publisher is a separate service, not slowed by the simulator
        return DEFAULT_STEP_COST_S[name]
    latency = float((inp.sim or {}).get("latency_s") or 0.0)
    return latency if latency > 0 else DEFAULT_STEP_COST_S.get(name, 1.0)


def _lease_s(name: str) -> float:
    """Worst-case time a step can hold its slot: attempts x (timeout + longest backoff) + margin."""
    options = ACTIVITY_OPTIONS[name]
    retry = options["retry_policy"]
    per_attempt = (options["start_to_close_timeout"].total_seconds()
                   + retry.maximum_interval.total_seconds())
    return per_attempt * retry.maximum_attempts + 30.0


class _Stop(Exception):
    def __init__(self, reason: FailureReason, detail: str = "",
                 state: JobState = JobState.FAILED):
        super().__init__(detail)
        self.reason = reason
        self.detail = detail
        self.state = state


@workflow.defn
class JobWorkflow:
    @workflow.init
    def __init__(self, inp: JobInput) -> None:
        self._job_id = inp.job_id
        self._state = JobState.QUEUED
        self._steps = 0
        self._llm_calls = 0
        self._tokens = 0
        self._revisions = 0
        self._actions: list[str] = []
        self._reconciled = False
        self._ledger = EventLedger(inp.job_id)
        self._latencies: list[dict] = []
        self._deadline = _parse_ts(inp.deadline_at) if inp.deadline_at else None
        self._slot_granted = False
        self._late_results = 0
        self._assigned = ""            # request_id of the latest slot granted by the dispatcher
        self._slot_seq = 0
        self._slot_waits: list[float] = []

    @workflow.query
    def get_state(self) -> str:
        return self._state.value

    @workflow.query
    def get_approval(self) -> str:
        return self._ledger.active_approval_id or ""

    @workflow.signal
    def grant_slot(self) -> None:
        self._slot_granted = True

    @workflow.signal
    def slot_assigned(self, request_id: str) -> None:
        self._assigned = request_id

    @workflow.update
    def submit_event(self, ev: EventIn) -> EventAck:
        ack = self._ledger.handle(ev.event_id, ev.type, ev.payload, self._state, ev.received_at)
        workflow.logger.info(
            "event_handled job_id=%s event_id=%s type=%s outcome=%s state=%s",
            self._job_id, ev.event_id, ev.type, ack.outcome, ack.state)
        return ack

    @submit_event.validator
    def _validate_event(self, ev: EventIn) -> None:
        if not ev.event_id:
            raise ValueError("event_id must not be empty")
        if ev.type not in {t.value for t in EventType}:
            raise ValueError(f"unknown event type: {ev.type!r}")

    def _remaining(self) -> float | None:
        if self._deadline is None:
            return None
        return (self._deadline - workflow.now()).total_seconds()

    def _timeout_until_deadline(self) -> timedelta | None:
        remaining = self._remaining()
        return None if remaining is None else timedelta(seconds=max(remaining, 0))

    def _check_deadline(self, where: str) -> None:
        remaining = self._remaining()
        if remaining is not None and remaining <= 0:
            raise _Stop(FailureReason.DEADLINE_EXCEEDED, where, JobState.TIMED_OUT)

    def _check_stop(self, where: str) -> None:
        """Decision point: cancel has priority over the deadline."""
        if self._ledger.cancel_requested:
            note = f" ({self._ledger.cancel_reason})" if self._ledger.cancel_reason else ""
            raise _Stop(FailureReason.CANCEL_REQUESTED, f"{where}{note}", JobState.CANCELLED)
        self._check_deadline(where)

    def _transition(self, new: JobState) -> None:
        if not can_transition(self._state, new):
            raise RuntimeError(f"invalid transition {self._state.value} -> {new.value}")
        workflow.logger.info("state_transition job_id=%s %s -> %s",
                             self._job_id, self._state.value, new.value)
        self._state = new

    async def _wait_for_slot(self, inp: JobInput) -> None:
        if not inp.hold_in_queue:
            return
        self._check_stop("while queued")
        try:
            await workflow.wait_condition(
                lambda: self._slot_granted or self._ledger.cancel_requested,
                timeout=self._timeout_until_deadline())
        except asyncio.TimeoutError:
            raise _Stop(FailureReason.DEADLINE_EXCEEDED, "while queued",
                        JobState.TIMED_OUT) from None
        self._check_stop("while queued")

    def _record_slot_wait(self, requested_at: datetime) -> None:
        self._slot_waits.append(round((workflow.now() - requested_at).total_seconds(), 3))

    async def _acquire_slot(self, inp: JobInput, name: str) -> str:
        """Ask the dispatcher for an execution slot and wait for it (cancel > deadline > grant)."""
        self._check_stop(f"before {name}")
        self._slot_seq += 1
        request_id = f"{inp.job_id}:{self._slot_seq}:{name}"
        dispatcher = workflow.get_external_workflow_handle(DISPATCHER_ID)
        requested_at = workflow.now()
        try:
            await dispatcher.signal("request_slot", SlotRequest(
                request_id=request_id, workflow_id=workflow.info().workflow_id,
                tenant_id=inp.tenant_id, cost_s=_step_cost_s(inp, name),
                priority=inp.priority, lease_s=_lease_s(name)))
        except Exception as e:
            raise _Stop(FailureReason.DISPATCHER_UNAVAILABLE, f"{name}: {e}") from e
        try:
            await workflow.wait_condition(
                lambda: self._assigned == request_id or self._ledger.cancel_requested,
                timeout=self._timeout_until_deadline())
        except asyncio.TimeoutError:
            self._record_slot_wait(requested_at)     # an abandoned wait still counts as waiting
            await self._release_slot(request_id)
            raise _Stop(FailureReason.DEADLINE_EXCEEDED, f"while queued for {name}",
                        JobState.TIMED_OUT) from None
        if self._assigned != request_id:             # cancelled while waiting in the queue
            self._record_slot_wait(requested_at)
            await self._release_slot(request_id)
            self._check_stop(f"while queued for {name}")
        self._record_slot_wait(requested_at)
        if self._state is JobState.QUEUED:
            self._transition(JobState.RUNNING)
        return request_id

    async def _release_slot(self, request_id: str) -> None:
        try:
            await workflow.get_external_workflow_handle(DISPATCHER_ID).signal(
                "release_slot", request_id)
        except Exception:
            workflow.logger.warning("release_failed job_id=%s request_id=%s (the lease reclaims it)",
                                    self._job_id, request_id)

    async def _step(self, name, fn, inp: JobInput, payload: dict, limits: dict, llm: bool):
        if not inp.scheduled or name == "reconcile_publication":
            return await self._run_step(name, fn, inp, payload, limits, llm)
        request_id = await self._acquire_slot(inp, name)
        try:
            return await self._run_step(name, fn, inp, payload, limits, llm)
        finally:
            await self._release_slot(request_id)

    async def _run_step(self, name, fn, inp: JobInput, payload: dict, limits: dict, llm: bool):
        if name != "reconcile_publication":
            self._check_stop(f"before {name}")
        if self._steps >= limits["max_steps"]:
            raise _Stop(FailureReason.STEP_LIMIT, f"before {name}")
        if llm and self._llm_calls >= limits["max_llm_calls"]:
            raise _Stop(FailureReason.LLM_CALL_LIMIT, f"before {name}")
        if self._tokens >= limits["max_total_tokens"]:
            raise _Stop(FailureReason.TOKEN_BUDGET, f"before {name}")
        self._steps += 1
        if llm:
            self._llm_calls += 1
        step_input = StepInput(job_id=inp.job_id, tenant_id=inp.tenant_id,
                               mode=inp.mode, sim=inp.sim, payload=payload)
        try:
            res = await workflow.execute_activity(fn, step_input, **ACTIVITY_OPTIONS[name])
        except ActivityError as e:
            cause = e.cause
            if isinstance(cause, ApplicationError) and cause.type == "PermanentError":
                raise _Stop(FailureReason.PERMANENT_ERROR, f"{name}: {cause.message}") from e
            raise _Stop(FailureReason.RETRIES_EXHAUSTED, f"{name}: {cause}") from e
        if llm:
            self._tokens += res["prompt_tokens"] + res["completion_tokens"]
        if self._ledger.cancel_requested and name not in (
                "publish_report", "reconcile_publication"):
            self._late_results += 1
        return res

    async def _reconcile(self, inp: JobInput, stop: _Stop, limits: dict) -> dict:
        """publish_report exhausted its attempts: its outcome is uncertain, so ask the publisher."""
        try:
            res = await self._step("reconcile_publication", reconcile_publication,
                                   inp, {}, limits, False)
        except _Stop as lookup_failed:
            raise _Stop(FailureReason.PUBLICATION_UNKNOWN,
                        f"{stop.detail}; reconciliation failed: {lookup_failed.detail}"
                        ) from lookup_failed
        if not res["found"]:
            raise _Stop(FailureReason.RETRIES_EXHAUSTED,
                        f"{stop.detail}; reconciled: not committed") from stop
        self._reconciled = True
        return {"publication_id": res["publication_id"]}

    async def _gap(self, inp: JobInput) -> None:
        delay = float(inp.sim.get("inter_step_delay_s", 0))
        if delay <= 0:
            return
        try:  # durable timer; a cancel wakes the gap early
            await workflow.wait_condition(
                lambda: self._ledger.cancel_requested, timeout=timedelta(seconds=delay))
        except asyncio.TimeoutError:
            pass

    def _record_latency(self, kind: str, received_at: str) -> None:
        if not received_at:
            return
        sent = _parse_ts(received_at)
        latency = (workflow.now() - sent).total_seconds()
        self._latencies.append({"event": kind, "latency_s": round(latency, 4)})
        workflow.logger.info("event_applied job_id=%s type=%s latency_s=%.4f",
                             self._job_id, kind, latency)

    async def _await_approval(self) -> dict:
        self._check_stop("before approval request")
        approval_id = self._ledger.open_approval()
        self._transition(JobState.WAITING_EVENT)
        workflow.logger.info("approval_requested job_id=%s approval_id=%s",
                             self._job_id, approval_id)
        try:
            await workflow.wait_condition(
                lambda: self._ledger.decision is not None or self._ledger.cancel_requested,
                timeout=self._timeout_until_deadline())
        except asyncio.TimeoutError:
            raise _Stop(FailureReason.DEADLINE_EXCEEDED, "while waiting for approval",
                        JobState.TIMED_OUT) from None
        self._check_stop("while waiting for approval")
        decision = self._ledger.decision
        self._record_latency("approval_decision", decision.get("received_at", ""))
        self._ledger.close_approval()
        self._transition(JobState.RUNNING)
        return decision

    async def _review_loop(self, inp: JobInput, facts: dict, draft: dict, limits: dict) -> dict:
        while True:
            try:
                action = decide_after_draft(inp.approval_mode, draft)
            except ValueError as e:
                raise _Stop(FailureReason.INVALID_AGENT_ACTION, str(e)) from e
            self._actions.append(action)
            if action == "finish":
                return draft
            decision = await self._await_approval()
            if decision["decision"] == "approve":
                self._actions.append("finish")
                return draft
            if self._revisions >= limits["max_revisions"]:
                raise _Stop(FailureReason.REVISION_LIMIT,
                            f"draft rejected after {self._revisions} revision(s)")
            self._revisions += 1
            draft = await self._step(
                "generate_draft", generate_draft, inp,
                {"facts": facts["facts"], "reviewer_comment": decision["comment"]},
                limits, True)

    def _result(self, **kw) -> JobResult:
        overshoot = 0.0
        if self._deadline is not None:
            overshoot = round(
                max(0.0, (workflow.now() - self._deadline).total_seconds()), 3)
        return JobResult(job_id=self._job_id, state=self._state.value, steps=self._steps,
                         llm_calls=self._llm_calls, total_tokens=self._tokens,
                         actions=self._actions, reconciled=self._reconciled,
                         revisions=self._revisions,
                         event_counts=dict(self._ledger.counts),
                         event_latencies=list(self._latencies),
                         deadline_overshoot_s=overshoot,
                         late_results_discarded=self._late_results,
                         slot_wait_s=round(sum(self._slot_waits), 3),
                         slot_waits=list(self._slot_waits), **kw)

    def _finish_stopped(self, s: _Stop) -> JobResult:
        state, reason, detail = s.state, s.reason, s.detail
        if (self._ledger.cancel_requested
                and state in (JobState.FAILED, JobState.TIMED_OUT)
                and reason is not FailureReason.PUBLICATION_UNKNOWN):
            state, reason = JobState.CANCELLED, FailureReason.CANCEL_REQUESTED
            detail = f"{s.reason.value}: {s.detail}"
        self._transition(state)
        effect = ""
        if state is JobState.CANCELLED:
            self._record_latency("cancel", self._ledger.cancel_received_at)
            effect = "cancelled"
        return self._result(reason=reason.value, detail=detail, cancel_effect=effect)

    @workflow.run
    async def run(self, inp: JobInput) -> JobResult:
        limits = {**DEFAULT_LIMITS, **inp.limits}
        try:
            await self._wait_for_slot(inp)
            if not inp.scheduled:          # scheduled jobs leave QUEUED when the first slot is granted
                self._transition(JobState.RUNNING)
            self._actions.append("call_tool")
            docs = await self._step("fetch_documents", fetch_documents, inp, {}, limits, False)
            await self._gap(inp)
            facts = await self._step("extract_info", extract_info, inp,
                                     {"documents": docs}, limits, True)
            await self._gap(inp)
            draft = await self._step("generate_draft", generate_draft, inp,
                                     {"facts": facts["facts"]}, limits, True)
            draft = await self._review_loop(inp, facts, draft, limits)
            await self._gap(inp)
            try:
                pub = await self._step("publish_report", publish_report, inp,
                                       {"report": draft["draft"]}, limits, False)
            except _Stop as s:
                if s.reason is not FailureReason.RETRIES_EXHAUSTED:
                    raise
                pub = await self._reconcile(inp, s, limits)
        except _Stop as s:
            return self._finish_stopped(s)
        self._transition(JobState.SUCCEEDED)
        effect = "ignored_publication_completed" if self._ledger.cancel_requested else ""
        return self._result(publication_id=pub["publication_id"], report=draft["draft"],
                            cancel_effect=effect)