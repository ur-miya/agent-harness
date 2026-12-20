import pytest
from fastapi import HTTPException
from prometheus_client import REGISTRY

from harness.api.scheduling import (AdmissionGate, SchedulerMetrics, admit_or_reject,
                                    dispatcher_config_from_env)
from harness.scheduler.dispatcher import AdmissionView


class FakeHandle:
    def __init__(self, result=None, error=None):
        self.result, self.error = result, error

    async def query(self, *args, **kwargs):
        if self.error:
            raise self.error
        return self.result


class FakeClient:
    def __init__(self, handle):
        self.handle = handle

    def get_workflow_handle(self, workflow_id):
        return self.handle


def sample(name, **labels):
    return REGISTRY.get_sample_value(name, labels)


async def test_admission_accepts_when_the_dispatcher_says_yes():
    await admit_or_reject(FakeClient(FakeHandle(AdmissionView(True))), "A")


async def test_admission_rejects_with_429_and_counts_the_rejection():
    before = sample("harness_jobs_rejected_total", tenant_id="adm-A", reason="queue_full") or 0.0
    client = FakeClient(FakeHandle(AdmissionView(False, "queue_full")))
    with pytest.raises(HTTPException) as refused:
        await admit_or_reject(client, "adm-A")
    assert refused.value.status_code == 429
    assert refused.value.headers["Retry-After"] == "5"
    assert refused.value.detail["reason"] == "queue_full"
    after = sample("harness_jobs_rejected_total", tenant_id="adm-A", reason="queue_full")
    assert after == before + 1


async def test_admission_answers_503_when_the_dispatcher_is_unreachable():
    with pytest.raises(HTTPException) as refused:
        await admit_or_reject(FakeClient(FakeHandle(error=RuntimeError("down"))), "A")
    assert refused.value.status_code == 503


def test_metrics_follow_the_dispatcher_statistics():
    tracker = SchedulerMetrics()
    stats = {"queued": 3, "active": 2, "oldest_queued_age_s": 4.5,
             "queued_by_tenant": {"m-A": 3}, "active_by_tenant": {"m-A": 1, "m-B": 1},
             "granted_cost_s": {"m-A": 10.0, "m-B": 2.0}, "granted_steps": {"m-A": 4, "m-B": 1},
             "leases_expired": 0}
    tracker.update(stats)
    assert sample("harness_sched_queue_length_by_tenant", tenant_id="m-A") == 3
    assert sample("harness_sched_active_steps_by_tenant", tenant_id="m-B") == 1
    assert sample("harness_sched_oldest_queued_age_seconds") == 4.5
    cost_a = sample("harness_sched_granted_cost_seconds_total", tenant_id="m-A")
    stats.update(queued=0, queued_by_tenant={}, active_by_tenant={},
                 granted_cost_s={"m-A": 16.0, "m-B": 2.0})
    tracker.update(stats)
    assert sample("harness_sched_queue_length_by_tenant", tenant_id="m-A") == 0       # left the queue: back to 0
    assert sample("harness_sched_granted_cost_seconds_total", tenant_id="m-A") == cost_a + 6.0
    stats.update(granted_cost_s={"m-A": 1.0, "m-B": 2.0})              # dispatcher was replaced
    tracker.update(stats)
    assert sample("harness_sched_granted_cost_seconds_total", tenant_id="m-A") == cost_a + 7.0


def test_dispatcher_config_is_read_from_the_environment(monkeypatch):
    monkeypatch.setenv("SCHED_POLICY", "fifo")
    monkeypatch.setenv("SCHED_MAX_ACTIVE", "6")
    monkeypatch.setenv("SCHED_MAX_ACTIVE_PER_TENANT", "0")
    monkeypatch.setenv("SCHED_WEIGHTS", '{"vip": 2}')
    cfg = dispatcher_config_from_env()
    assert cfg.policy == "fifo" and cfg.max_active == 6
    assert cfg.max_active_per_tenant is None and cfg.weights == {"vip": 2}


STATS = {"queued": 1, "queued_by_tenant": {"A": 1}, "max_queued": 3, "max_queued_per_tenant": 2}


def test_gate_decides_from_cached_statistics_and_counts_its_own_admissions():
    gate = AdmissionGate(clock=lambda: 0.0)
    assert gate.decide("A") is None                       # nothing known yet: ask the dispatcher
    gate.update(STATS)
    assert gate.decide("A").accepted                      # A: 1 queued + 1 admitted by the gate
    refused = gate.decide("A")
    assert not refused.accepted and refused.reason == "tenant_queue_full"
    assert gate.decide("B").accepted
    assert gate.decide("C").reason == "queue_full"        # 1 queued + 2 admitted = bound of 3
    gate.update({**STATS, "queued": 0, "queued_by_tenant": {}})
    assert gate.decide("A").accepted                      # a refresh replaces the estimate


def test_gate_does_not_trust_stale_statistics():
    now = [0.0]
    gate = AdmissionGate(clock=lambda: now[0])
    gate.update(STATS)
    now[0] = 10.0
    assert gate.decide("A") is None


async def test_admission_with_a_fresh_gate_sends_no_query():
    gate = AdmissionGate(clock=lambda: 0.0)
    gate.update({**STATS, "queued_by_tenant": {"A": 2}})
    client = FakeClient(FakeHandle(error=RuntimeError("the dispatcher must not be queried")))
    with pytest.raises(HTTPException) as refused:
        await admit_or_reject(client, "A", gate)
    assert refused.value.status_code == 429               # a query would have given 503