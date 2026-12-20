import asyncio
import json
import os
import time
from datetime import timedelta

from fastapi import HTTPException

from harness import metrics
from harness.scheduler.dispatcher import (DISPATCHER_ID, AdmissionView, DispatcherConfig,
                                          DispatcherWorkflow)

RETRY_AFTER_S = 5


def dispatcher_config_from_env() -> DispatcherConfig:
    per_tenant = int(os.getenv("SCHED_MAX_ACTIVE_PER_TENANT", "2"))
    return DispatcherConfig(
        policy=os.getenv("SCHED_POLICY", "fair"),
        max_active=int(os.getenv("SCHED_MAX_ACTIVE", "4")),
        max_active_per_tenant=per_tenant or None,
        max_queued=int(os.getenv("SCHED_MAX_QUEUED", "200")),
        max_queued_per_tenant=int(os.getenv("SCHED_MAX_QUEUED_PER_TENANT", "100")),
        quantum_s=float(os.getenv("SCHED_QUANTUM_S", "1.0")),
        aging_s=float(os.getenv("SCHED_AGING_S", "30")),
        weights=json.loads(os.getenv("SCHED_WEIGHTS", "{}")),
    )


STALE_AFTER_S = 5.0


class AdmissionGate:
    """Admission decisions from the latest dispatcher statistics, without a query per request.

    A query is a workflow task of the dispatcher, so one query per create request competes with the
    scheduling itself and fails under bursts. The gate uses the statistics that the metrics poller
    fetches anyway and counts the jobs it has admitted since the last refresh, so a burst cannot
    overshoot the queue bound by more than the refresh interval allows.
    """

    def __init__(self, clock=time.monotonic) -> None:
        self._clock = clock
        self._stats: dict | None = None
        self._at = 0.0
        self._extra_total = 0
        self._extra: dict[str, int] = {}

    def update(self, stats: dict) -> None:
        self._stats, self._at = stats, self._clock()
        self._extra_total, self._extra = 0, {}

    def decide(self, tenant_id: str) -> AdmissionView | None:
        st = self._stats
        if st is None or self._clock() - self._at > STALE_AFTER_S:
            return None
        if "max_queued" not in st or "max_queued_per_tenant" not in st:
            return None
        if st["queued"] + self._extra_total >= st["max_queued"]:
            return AdmissionView(False, "queue_full")
        mine = st["queued_by_tenant"].get(tenant_id, 0) + self._extra.get(tenant_id, 0)
        if mine >= st["max_queued_per_tenant"]:
            return AdmissionView(False, "tenant_queue_full")
        self._extra_total += 1                       # its first step will join the queue shortly
        self._extra[tenant_id] = self._extra.get(tenant_id, 0) + 1
        return AdmissionView(True)


async def _ask_dispatcher(client, tenant_id: str) -> AdmissionView:
    handle = client.get_workflow_handle(DISPATCHER_ID)
    try:
        return await handle.query(DispatcherWorkflow.check_admission, tenant_id,
                                  rpc_timeout=timedelta(seconds=2))
    except Exception as e:
        raise HTTPException(503, "scheduler unavailable",
                            headers={"Retry-After": str(RETRY_AFTER_S)}) from e


async def admit_or_reject(client, tenant_id: str, gate: AdmissionGate | None = None) -> None:
    view = gate.decide(tenant_id) if gate is not None else None
    if view is None:
        view = await _ask_dispatcher(client, tenant_id)
    if not view.accepted:
        metrics.JOBS_REJECTED.labels(tenant_id, view.reason).inc()
        raise HTTPException(429, {"reason": view.reason, "retry_after_s": RETRY_AFTER_S},
                            headers={"Retry-After": str(RETRY_AFTER_S)})


class SchedulerMetrics:
    """Copies the dispatcher statistics into Prometheus metrics.

    Gauges follow the current state; the cumulative values reported by the dispatcher are turned
    into counter increments, and a decrease (the dispatcher was replaced) counts as a reset.
    """

    def __init__(self) -> None:
        self._tenants: set[str] = set()
        self._last: dict[tuple[str, str], float] = {}

    def _increase(self, counter, kind: str, tenant: str, total: float) -> None:
        last = self._last.get((kind, tenant), 0.0)
        delta = total - last if total >= last else total
        if delta > 0:
            (counter.labels(tenant) if tenant else counter).inc(delta)
        self._last[(kind, tenant)] = total

    def update(self, stats: dict) -> None:
        metrics.SCHED_QUEUED_TOTAL.set(stats["queued"])
        metrics.SCHED_ACTIVE_TOTAL.set(stats["active"])
        metrics.SCHED_OLDEST_AGE.set(stats["oldest_queued_age_s"])
        self._tenants |= (set(stats["queued_by_tenant"]) | set(stats["active_by_tenant"])
                          | set(stats["granted_cost_s"]))
        for tenant in self._tenants:               # tenants that left the queue go back to 0
            metrics.SCHED_QUEUED.labels(tenant).set(stats["queued_by_tenant"].get(tenant, 0))
            metrics.SCHED_ACTIVE.labels(tenant).set(stats["active_by_tenant"].get(tenant, 0))
        for tenant, cost in stats["granted_cost_s"].items():
            self._increase(metrics.SCHED_GRANTED_COST, "cost", tenant, cost)
        for tenant, steps in stats["granted_steps"].items():
            self._increase(metrics.SCHED_GRANTED_STEPS, "steps", tenant, steps)
        self._increase(metrics.SCHED_LEASES_EXPIRED, "expired", "", stats["leases_expired"])


async def poll_scheduler_metrics(client, interval_s: float = 1.0,
                                 gate: AdmissionGate | None = None) -> None:
    handle = client.get_workflow_handle(DISPATCHER_ID)
    tracker = SchedulerMetrics()
    while True:
        try:
            stats = await handle.query(DispatcherWorkflow.get_stats,
                                       rpc_timeout=timedelta(seconds=2))
            tracker.update(stats)
            if gate is not None:
                gate.update(stats)
        except asyncio.CancelledError:
            raise
        except Exception:
            pass                                   # dispatcher or worker is down: keep old values
        await asyncio.sleep(interval_s)