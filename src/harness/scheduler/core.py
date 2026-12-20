from __future__ import annotations

from collections import deque
from dataclasses import asdict, dataclass, field
from enum import Enum


class Policy(str, Enum):
    FIFO = "fifo"
    FAIR = "fair"


@dataclass(frozen=True)
class SchedulerConfig:
    policy: Policy = Policy.FAIR
    max_active: int = 4                       # concurrently executing steps, all tenants
    max_active_per_tenant: int | None = 2     # None disables the per-tenant cap
    max_queued: int = 200                     # admission bound, all tenants
    max_queued_per_tenant: int = 100          # admission bound per tenant
    quantum_s: float = 1.0                    # DRR credit (seconds of work) per visit at weight 1
    aging_s: float = 30.0                     # waiting time that raises priority by one level
    weights: dict = field(default_factory=dict)   # tenant_id -> weight, default 1.0

    def __post_init__(self) -> None:
        if self.max_active < 1:
            raise ValueError("max_active must be >= 1")
        if self.max_active_per_tenant is not None and self.max_active_per_tenant < 1:
            raise ValueError("max_active_per_tenant must be >= 1 or None")
        if self.quantum_s <= 0 or self.aging_s <= 0:
            raise ValueError("quantum_s and aging_s must be > 0")
        if any(w <= 0 for w in self.weights.values()):
            raise ValueError("weights must be > 0")

    def weight(self, tenant_id: str) -> float:
        return float(self.weights.get(tenant_id, 1.0))


@dataclass
class StepRequest:
    request_id: str            # unique per step request, for example f"{job_id}:{step}:{n}"
    job_id: str
    tenant_id: str
    cost_s: float              # estimated duration of the step, in seconds
    enqueued_at: float
    priority: int = 1          # larger means more urgent; only orders requests inside a tenant
    lease_s: float = 300.0     # a grant is reclaimed after this many seconds without release
    seq: int = 0               # arrival number, assigned by the scheduler
    granted_at: float | None = None


@dataclass(frozen=True)
class Admission:
    accepted: bool
    reason: str = ""           # "queue_full" or "tenant_queue_full" when rejected


class Scheduler:
    def __init__(self, cfg: SchedulerConfig) -> None:
        self.cfg = cfg
        self._seq = 0
        self._queued: dict[str, StepRequest] = {}            # arrival order
        self._by_tenant: dict[str, list[StepRequest]] = {}   # backlogged tenants only
        self._ring: deque[str] = deque()                     # backlogged tenants, DRR order
        self._deficit: dict[str, float] = {}
        self._in_visit: str | None = None
        self._active: dict[str, StepRequest] = {}
        self._active_by_tenant: dict[str, int] = {}
        self._granted_cost: dict[str, float] = {}
        self._granted_steps: dict[str, int] = {}
        self._leases_expired = 0

    #  admission and queueing 
    def admit(self, tenant_id: str) -> Admission:
        if len(self._queued) >= self.cfg.max_queued:
            return Admission(False, "queue_full")
        if len(self._by_tenant.get(tenant_id, ())) >= self.cfg.max_queued_per_tenant:
            return Admission(False, "tenant_queue_full")
        return Admission(True)

    def enqueue(self, req: StepRequest) -> bool:
        if req.request_id in self._queued or req.request_id in self._active:
            return False
        if req.cost_s <= 0:
            raise ValueError("cost_s must be > 0")
        self._seq += 1
        req.seq = self._seq
        self._queued[req.request_id] = req
        backlog = self._by_tenant.setdefault(req.tenant_id, [])
        backlog.append(req)
        if len(backlog) == 1:
            self._ring.append(req.tenant_id)
        return True

    def _remove_queued(self, req: StepRequest) -> None:
        del self._queued[req.request_id]
        backlog = self._by_tenant[req.tenant_id]
        backlog.remove(req)
        if not backlog:                      # tenant is no longer backlogged: DRR resets its credit
            del self._by_tenant[req.tenant_id]
            self._ring.remove(req.tenant_id)
            self._deficit.pop(req.tenant_id, None)
            if self._in_visit == req.tenant_id:
                self._in_visit = None

    #  dispatching 
    def _eligible(self, tenant_id: str) -> bool:
        cap = self.cfg.max_active_per_tenant
        return cap is None or self._active_by_tenant.get(tenant_id, 0) < cap

    def _head(self, tenant_id: str, now: float) -> StepRequest:
        aging = self.cfg.aging_s

        def key(r: StepRequest):
            aged = int(max(0.0, now - r.enqueued_at) // aging)
            return (-(r.priority + aged), r.seq)

        return min(self._by_tenant[tenant_id], key=key)

    def _next_fifo(self) -> StepRequest | None:
        for req in self._queued.values():
            if self._eligible(req.tenant_id):
                self._remove_queued(req)
                return req
        return None

    def _next_fair(self, now: float) -> StepRequest | None:
        skipped = 0
        while self._ring:
            if skipped >= len(self._ring):
                return None                  # every backlogged tenant is at its concurrency cap
            tenant = self._ring[0]
            if not self._eligible(tenant):
                self._ring.rotate(-1)
                self._in_visit = None
                skipped += 1
                continue
            skipped = 0
            head = self._head(tenant, now)
            if self._in_visit != tenant:     # a new visit: grant the tenant its quantum
                self._deficit[tenant] = (self._deficit.get(tenant, 0.0)
                                         + self.cfg.quantum_s * self.cfg.weight(tenant))
                self._in_visit = tenant
            if self._deficit[tenant] >= head.cost_s:
                self._deficit[tenant] -= head.cost_s
                self._remove_queued(head)
                if tenant in self._by_tenant:        # still backlogged: end the visit if out of credit
                    if self._deficit[tenant] < self._head(tenant, now).cost_s:
                        self._ring.rotate(-1)
                        self._in_visit = None
                return head
            self._ring.rotate(-1)            # not enough credit yet; credit is kept for the next visit
            self._in_visit = None
        return None

    def dispatch(self, now: float) -> list[StepRequest]:
        granted: list[StepRequest] = []
        while len(self._active) < self.cfg.max_active:
            req = self._next_fifo() if self.cfg.policy is Policy.FIFO else self._next_fair(now)
            if req is None:
                break
            req.granted_at = now
            self._active[req.request_id] = req
            t = req.tenant_id
            self._active_by_tenant[t] = self._active_by_tenant.get(t, 0) + 1
            self._granted_cost[t] = self._granted_cost.get(t, 0.0) + req.cost_s
            self._granted_steps[t] = self._granted_steps.get(t, 0) + 1
            granted.append(req)
        return granted

    #  completion, cancellation, leases
    def release(self, request_id: str) -> bool:
        req = self._active.pop(request_id, None)
        if req is None:
            return False
        left = self._active_by_tenant.get(req.tenant_id, 1) - 1
        if left > 0:
            self._active_by_tenant[req.tenant_id] = left
        else:
            self._active_by_tenant.pop(req.tenant_id, None)
        return True

    def cancel(self, request_id: str) -> str:
        req = self._queued.get(request_id)
        if req is not None:
            self._remove_queued(req)
            return "queued"
        return "active" if self.release(request_id) else "unknown"

    def expire_leases(self, now: float) -> list[str]:
        expired = [r.request_id for r in self._active.values()
                   if r.granted_at is not None and now - r.granted_at >= r.lease_s]
        for request_id in expired:
            self.release(request_id)
        self._leases_expired += len(expired)
        return expired

    def next_lease_expiry(self) -> float | None:
        times = [r.granted_at + r.lease_s for r in self._active.values() if r.granted_at is not None]
        return min(times) if times else None

    #  persistence (continue-as-new) 
    def snapshot(self) -> dict:
        return {
            "seq": self._seq,
            "queued": [asdict(r) for r in self._queued.values()],     # arrival order
            "active": [asdict(r) for r in self._active.values()],
            "ring": list(self._ring),
            "deficit": dict(self._deficit),
            "in_visit": self._in_visit,
            "granted_cost": dict(self._granted_cost),
            "granted_steps": dict(self._granted_steps),
            "leases_expired": self._leases_expired,
        }

    @classmethod
    def from_snapshot(cls, cfg: SchedulerConfig, snap: dict) -> Scheduler:
        s = cls(cfg)
        s._seq = snap["seq"]
        for data in snap["queued"]:
            r = StepRequest(**data)
            s._queued[r.request_id] = r
            s._by_tenant.setdefault(r.tenant_id, []).append(r)
        for data in snap["active"]:
            r = StepRequest(**data)
            s._active[r.request_id] = r
            s._active_by_tenant[r.tenant_id] = s._active_by_tenant.get(r.tenant_id, 0) + 1
        s._ring = deque(snap["ring"])
        s._deficit = dict(snap["deficit"])
        s._in_visit = snap["in_visit"]
        s._granted_cost = dict(snap["granted_cost"])
        s._granted_steps = dict(snap["granted_steps"])
        s._leases_expired = snap["leases_expired"]
        return s

    #  observability 
    def stats(self, now: float) -> dict:
        oldest = max((now - r.enqueued_at for r in self._queued.values()), default=0.0)
        return {
            "queued": len(self._queued),
            "active": len(self._active),
            "queued_by_tenant": {t: len(v) for t, v in self._by_tenant.items()},
            "active_by_tenant": dict(self._active_by_tenant),
            "oldest_queued_age_s": round(oldest, 3),
            "granted_cost_s": dict(self._granted_cost),
            "granted_steps": dict(self._granted_steps),
            "leases_expired": self._leases_expired,
        }