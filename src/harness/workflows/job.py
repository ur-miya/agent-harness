from dataclasses import dataclass, field

from temporalio import workflow
from temporalio.exceptions import ActivityError, ApplicationError

with workflow.unsafe.imports_passed_through():
    from harness.activities.policies import ACTIVITY_OPTIONS
    from harness.activities.steps import (
        StepInput, extract_info, fetch_documents, generate_draft, publish_report,
    )
    from harness.models import AgentAction, FailureReason, JobState, can_transition

DEFAULT_LIMITS = {"max_steps": 8, "max_llm_calls": 4, "max_total_tokens": 20000}

@dataclass
class JobInput:
    job_id: str
    tenant_id: str
    mode: str = "sim"
    sim: dict = field(default_factory=dict)
    limits: dict = field(default_factory=dict)
    priority: int = 1
    deadline_at: str = ""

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

class _Stop(Exception):
    def __init__(self, reason: FailureReason, detail: str = ""):
        super().__init__(detail)
        self.reason = reason
        self.detail = detail

def decide_after_draft() -> AgentAction:
    """Agent decision point. Day 4 adds 'request_approval'."""
    return "finish"

@workflow.defn
class JobWorkflow:
    def __init__(self) -> None:
        self._state = JobState.QUEUED
        self._steps = 0
        self._llm_calls = 0
        self._tokens = 0
        self._actions: list[str] = []

    @workflow.query
    def get_state(self) -> str:
        return self._state.value

    def _transition(self, new: JobState) -> None:
        if not can_transition(self._state, new):
            raise RuntimeError(f"invalid transition {self._state.value} -> {new.value}")
        workflow.logger.info("state_transition %s -> %s", self._state.value, new.value)
        self._state = new

    async def _step(self, name, fn, inp: JobInput, payload: dict, limits: dict, llm: bool):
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
        return res

    def _result(self, **kw) -> JobResult:
        return JobResult(job_id=self._job_id, state=self._state.value, steps=self._steps,
                         llm_calls=self._llm_calls, total_tokens=self._tokens,
                         actions=self._actions, **kw)

    @workflow.run
    async def run(self, inp: JobInput) -> JobResult:
        self._job_id = inp.job_id
        limits = {**DEFAULT_LIMITS, **inp.limits}
        self._transition(JobState.RUNNING)
        try:
            self._actions.append("call_tool")
            docs = await self._step("fetch_documents", fetch_documents, inp, {}, limits, False)
            facts = await self._step("extract_info", extract_info, inp,
                                     {"documents": docs}, limits, True)
            draft = await self._step("generate_draft", generate_draft, inp,
                                     {"facts": facts["facts"]}, limits, True)
            action = decide_after_draft()
            self._actions.append(action)
            pub = await self._step("publish_report", publish_report, inp,
                                   {"report": draft["draft"]}, limits, False)
        except _Stop as s:
            self._transition(JobState.FAILED)
            return self._result(reason=s.reason.value, detail=s.detail)
        self._transition(JobState.SUCCEEDED)
        return self._result(publication_id=pub["publication_id"], report=draft["draft"])