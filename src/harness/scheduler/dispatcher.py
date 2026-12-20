import asyncio
import dataclasses
from dataclasses import dataclass, field
from datetime import timedelta

from temporalio import workflow
from temporalio.client import Client
from temporalio.common import WorkflowIDConflictPolicy

with workflow.unsafe.imports_passed_through():
    from harness.scheduler.core import Policy, Scheduler, SchedulerConfig, StepRequest

DISPATCHER_ID = "dispatcher"


@dataclass
class DispatcherConfig:
    policy: str = "fair"                       # "fair" or "fifo"
    max_active: int = 4
    max_active_per_tenant: int | None = 2
    max_queued: int = 200
    max_queued_per_tenant: int = 100
    quantum_s: float = 1.0
    aging_s: float = 30.0
    weights: dict[str, float] = field(default_factory=dict)
    max_history_events: int = 5000             # continue-as-new threshold (history length)
    snapshot: dict | None = None               # state handed over by continue-as-new

    def to_scheduler_config(self) -> SchedulerConfig:
        return SchedulerConfig(
            policy=Policy(self.policy), max_active=self.max_active,
            max_active_per_tenant=self.max_active_per_tenant, max_queued=self.max_queued,
            max_queued_per_tenant=self.max_queued_per_tenant, quantum_s=self.quantum_s,
            aging_s=self.aging_s, weights=dict(self.weights))


@dataclass
class SlotRequest:
    request_id: str
    workflow_id: str                           # the job workflow that receives the grant
    tenant_id: str
    cost_s: float
    priority: int = 1
    lease_s: float = 300.0


@dataclass
class AdmissionView:
    accepted: bool
    reason: str = ""


@workflow.defn
class DispatcherWorkflow:
    @workflow.init
    def __init__(self, cfg: DispatcherConfig) -> None:
        snap = cfg.snapshot
        if snap:                                   # a continuation: take over the previous state
            self._sched = Scheduler.from_snapshot(cfg.to_scheduler_config(), snap["scheduler"])
            self._grants_sent = snap["grants_sent"]
            self._grants_failed = snap["grants_failed"]
            self._generation = snap["generation"]
        else:
            self._sched = Scheduler(cfg.to_scheduler_config())
            self._grants_sent = 0
            self._grants_failed = 0
            self._generation = 0
        self._dirty = False

    @workflow.signal
    def request_slot(self, r: SlotRequest) -> None:
        self._sched.enqueue(StepRequest(
            request_id=r.request_id, job_id=r.workflow_id, tenant_id=r.tenant_id,
            cost_s=max(r.cost_s, 0.01), enqueued_at=workflow.now().timestamp(),
            priority=r.priority, lease_s=r.lease_s))
        self._dirty = True

    @workflow.signal
    def release_slot(self, request_id: str) -> None:
        self._sched.cancel(request_id)
        self._dirty = True

    @workflow.query
    def check_admission(self, tenant_id: str) -> AdmissionView:
        decision = self._sched.admit(tenant_id)
        return AdmissionView(decision.accepted, decision.reason)

    @workflow.query
    def get_stats(self) -> dict:
        stats = self._sched.stats(workflow.now().timestamp())
        stats.update(policy=self._sched.cfg.policy.value, grants_sent=self._grants_sent,
                     grants_failed=self._grants_failed, generation=self._generation,
                     max_queued=self._sched.cfg.max_queued,
                     max_queued_per_tenant=self._sched.cfg.max_queued_per_tenant)
        return stats

    async def _notify(self, granted: list[StepRequest]) -> None:
        results = await asyncio.gather(
            *[workflow.get_external_workflow_handle(r.job_id).signal("slot_assigned", r.request_id)
              for r in granted],
            return_exceptions=True)
        for req, result in zip(granted, results):
            if isinstance(result, BaseException):      # the job is gone: take the slot back
                self._grants_failed += 1
                self._sched.release(req.request_id)
                self._dirty = True
            else:
                self._grants_sent += 1

    def _should_continue_as_new(self, cfg: DispatcherConfig) -> bool:
        info = workflow.info()
        return (info.is_continue_as_new_suggested()
                or info.get_current_history_length() >= cfg.max_history_events)

    def _continuation(self, cfg: DispatcherConfig) -> DispatcherConfig:
        return dataclasses.replace(cfg, snapshot={
            "scheduler": self._sched.snapshot(), "grants_sent": self._grants_sent,
            "grants_failed": self._grants_failed, "generation": self._generation + 1})

    @workflow.run
    async def run(self, cfg: DispatcherConfig) -> None:
        while True:
            self._dirty = False
            now = workflow.now().timestamp()
            self._sched.expire_leases(now)
            granted = self._sched.dispatch(now)
            if granted:
                await self._notify(granted)
            if self._should_continue_as_new(cfg):
                workflow.continue_as_new(self._continuation(cfg))
            expiry = self._sched.next_lease_expiry()
            timeout = None
            if expiry is not None:
                timeout = timedelta(seconds=max(expiry - workflow.now().timestamp(), 0.001))
            try:
                await workflow.wait_condition(lambda: self._dirty, timeout=timeout)
            except asyncio.TimeoutError:
                pass


async def ensure_dispatcher(client: Client, cfg: DispatcherConfig, task_queue: str,
                            replace: bool = False) -> None:
    if replace:
        try:
            await client.get_workflow_handle(DISPATCHER_ID).terminate("replaced by a new configuration")
        except Exception:
            pass                 
    await client.start_workflow(
        DispatcherWorkflow.run, cfg, id=DISPATCHER_ID, task_queue=task_queue,
        id_conflict_policy=WorkflowIDConflictPolicy.USE_EXISTING)