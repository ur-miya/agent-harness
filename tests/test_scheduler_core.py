import json
import random

from harness.scheduler.core import Policy, Scheduler, SchedulerConfig, StepRequest


def req(i, tenant, cost=1.0, t=0.0, prio=1, lease=300.0, rid=None):
    return StepRequest(request_id=rid or f"r{i}", job_id=f"j{i}", tenant_id=tenant,
                       cost_s=cost, enqueued_at=t, priority=prio, lease_s=lease)


def drain(s, now=0.0):
    """Serve one request at a time and return the granted requests in order."""
    order = []
    while True:
        granted = s.dispatch(now)
        if not granted:
            return order
        for r in granted:
            order.append(r)
            s.release(r.request_id)


def test_global_limit_is_never_exceeded():
    s = Scheduler(SchedulerConfig(max_active=3, max_active_per_tenant=None))
    for i in range(10):
        s.enqueue(req(i, "A"))
    assert len(s.dispatch(0.0)) == 3
    assert s.dispatch(0.0) == []
    s.release("r0")
    assert len(s.dispatch(0.0)) == 1
    assert s.stats(0.0)["active"] == 3


def test_per_tenant_limit_leaves_slots_for_other_tenants():
    s = Scheduler(SchedulerConfig(max_active=4, max_active_per_tenant=1))
    for i in range(5):
        s.enqueue(req(i, "A"))
    s.enqueue(req(9, "B"))
    assert len(s.dispatch(0.0)) == 2
    assert s.stats(0.0)["active_by_tenant"] == {"A": 1, "B": 1}


def test_fifo_serves_in_arrival_order():
    s = Scheduler(SchedulerConfig(policy=Policy.FIFO, max_active=1, max_active_per_tenant=None))
    for i, tenant in enumerate(["A", "A", "A", "B"]):
        s.enqueue(req(i, tenant))
    assert [r.request_id for r in drain(s)] == ["r0", "r1", "r2", "r3"]


def test_fair_policy_alternates_between_tenants():
    s = Scheduler(SchedulerConfig(policy=Policy.FAIR, max_active=1, max_active_per_tenant=None,
                                  quantum_s=1.0))
    for i in range(6):
        s.enqueue(req(i, "A"))
    for i in range(6, 8):
        s.enqueue(req(i, "B"))
    assert [r.tenant_id for r in drain(s)] == ["A", "B", "A", "B", "A", "A", "A", "A"]


def test_noisy_tenant_does_not_delay_a_quiet_tenant():
    def position_of_quiet(policy):
        s = Scheduler(SchedulerConfig(policy=policy, max_active=1, max_active_per_tenant=None))
        for i in range(50):
            s.enqueue(req(i, "noisy"))
        s.enqueue(req(99, "quiet"))
        return [r.tenant_id for r in drain(s)].index("quiet")

    assert position_of_quiet(Policy.FIFO) == 50
    assert position_of_quiet(Policy.FAIR) <= 1


def test_work_share_is_equal_even_when_step_costs_differ():
    s = Scheduler(SchedulerConfig(policy=Policy.FAIR, max_active=1, max_active_per_tenant=None,
                                  quantum_s=1.0))
    for i in range(400):
        s.enqueue(req(i, "short", cost=1.0))
        s.enqueue(req(1000 + i, "long", cost=10.0))
    for _ in range(300):
        for r in s.dispatch(0.0):
            s.release(r.request_id)
    cost = s.stats(0.0)["granted_cost_s"]
    assert abs(cost["short"] - cost["long"]) <= 20.0       # bounded by two maximum step costs
    assert s.stats(0.0)["granted_steps"]["short"] > 5 * s.stats(0.0)["granted_steps"]["long"]


def test_weights_split_work_proportionally():
    s = Scheduler(SchedulerConfig(policy=Policy.FAIR, max_active=1, max_active_per_tenant=None,
                                  quantum_s=1.0, weights={"A": 2.0, "B": 1.0}))
    for i in range(400):
        s.enqueue(req(i, "A"))
        s.enqueue(req(1000 + i, "B"))
    for _ in range(300):
        for r in s.dispatch(0.0):
            s.release(r.request_id)
    steps = s.stats(0.0)["granted_steps"]
    assert abs(steps["A"] - 200) <= 3 and abs(steps["B"] - 100) <= 3


def test_aging_prevents_starvation_inside_a_tenant():
    s = Scheduler(SchedulerConfig(policy=Policy.FAIR, max_active=1, max_active_per_tenant=None,
                                  aging_s=10.0))
    s.enqueue(req(0, "A", prio=0, t=0.0, rid="low"))
    served_at = None
    for now in range(0, 60):
        s.enqueue(req(now + 1, "A", prio=2, t=float(now)))
        for r in s.dispatch(float(now)):
            s.release(r.request_id)
            if r.request_id == "low":
                served_at = now
        if served_at is not None:
            break
    assert served_at is not None and served_at <= 20


def test_without_aging_a_low_priority_request_starves():
    s = Scheduler(SchedulerConfig(policy=Policy.FAIR, max_active=1, max_active_per_tenant=None,
                                  aging_s=1e9))
    s.enqueue(req(0, "A", prio=0, t=0.0, rid="low"))
    for now in range(0, 60):
        s.enqueue(req(now + 1, "A", prio=2, t=float(now)))
        for r in s.dispatch(float(now)):
            s.release(r.request_id)
            assert r.request_id != "low"


def test_admission_rejects_when_queue_limits_are_reached():
    s = Scheduler(SchedulerConfig(max_queued=3, max_queued_per_tenant=2))
    assert s.admit("A").accepted
    s.enqueue(req(0, "A"))
    s.enqueue(req(1, "A"))
    refused = s.admit("A")
    assert not refused.accepted and refused.reason == "tenant_queue_full"
    s.enqueue(req(2, "B"))
    refused = s.admit("B")
    assert not refused.accepted and refused.reason == "queue_full"


def test_lease_expiry_reclaims_a_slot_that_was_never_released():
    s = Scheduler(SchedulerConfig(max_active=1, max_active_per_tenant=None))
    s.enqueue(req(0, "A", lease=10.0))
    s.enqueue(req(1, "A"))
    assert [r.request_id for r in s.dispatch(0.0)] == ["r0"]
    assert s.expire_leases(5.0) == []
    assert s.expire_leases(10.0) == ["r0"]
    assert [r.request_id for r in s.dispatch(10.0)] == ["r1"]
    assert s.release("r0") is False                         # a late release is harmless
    assert s.stats(10.0)["leases_expired"] == 1


def test_cancel_removes_queued_and_active_requests():
    s = Scheduler(SchedulerConfig(max_active=1, max_active_per_tenant=None))
    s.enqueue(req(0, "A"))
    s.enqueue(req(1, "A"))
    s.dispatch(0.0)
    assert s.cancel("r1") == "queued"
    assert s.cancel("r0") == "active"
    assert s.cancel("nope") == "unknown"
    assert s.stats(0.0)["queued"] == 0 and s.stats(0.0)["active"] == 0
    assert s.enqueue(req(2, "A")) and len(s.dispatch(0.0)) == 1


def test_enqueue_is_idempotent_by_request_id():
    s = Scheduler(SchedulerConfig())
    assert s.enqueue(req(0, "A")) is True
    assert s.enqueue(req(0, "A")) is False
    assert s.stats(0.0)["queued"] == 1


def test_oldest_queued_age_is_reported():
    s = Scheduler(SchedulerConfig(max_active=1, max_active_per_tenant=None))
    s.enqueue(req(0, "A", t=0.0))
    s.enqueue(req(1, "A", t=4.0))
    s.dispatch(5.0)
    assert s.stats(10.0)["oldest_queued_age_s"] == 6.0


def test_random_operations_keep_the_invariants():
    rng = random.Random(1)
    for policy in (Policy.FIFO, Policy.FAIR):
        cfg = SchedulerConfig(policy=policy, max_active=3, max_active_per_tenant=2,
                              weights={"t0": 2.0})
        s = Scheduler(cfg)
        ids, now = 0, 0.0
        for _ in range(3000):
            now += rng.random()
            op = rng.choice(["enqueue", "enqueue", "dispatch", "release", "cancel", "expire"])
            if op == "enqueue":
                ids += 1
                s.enqueue(req(ids, f"t{rng.randrange(4)}", cost=rng.choice([1.0, 5.0, 10.0]),
                              t=now, prio=rng.randrange(3), lease=20.0))
            elif op == "dispatch":
                s.dispatch(now)
            elif op == "release" and s._active:
                s.release(rng.choice(list(s._active)))
            elif op == "cancel" and ids:
                s.cancel(f"r{rng.randrange(1, ids + 1)}")
            elif op == "expire":
                s.expire_leases(now)
            st = s.stats(now)
            assert st["active"] <= cfg.max_active
            assert all(n <= cfg.max_active_per_tenant for n in st["active_by_tenant"].values())
            assert st["queued"] == sum(st["queued_by_tenant"].values())
            assert set(s._ring) == set(s._by_tenant)
            assert len(s._ring) == len(set(s._ring))


def test_next_lease_expiry_is_the_earliest_active_lease():
    s = Scheduler(SchedulerConfig(max_active=2, max_active_per_tenant=None))
    assert s.next_lease_expiry() is None
    s.enqueue(req(0, "A", lease=30.0))
    s.enqueue(req(1, "A", lease=10.0))
    s.dispatch(5.0)
    assert s.next_lease_expiry() == 15.0
    s.release("r1")
    assert s.next_lease_expiry() == 35.0


def _script(s, step):
    """A deterministic sequence of operations; returns what the scheduler decided."""
    log = []
    for i in range(step * 6, step * 6 + 6):
        tenant = "ABC"[i % 3] if i % 4 else "A"
        s.enqueue(req(100 + i, tenant, cost=0.5 + (i % 5), t=float(i), prio=1 + (i % 2)))
    now = float(step * 6 + 6)
    for r in s.dispatch(now):
        log.append(r.request_id)
    for rid in sorted(s.snapshot()["active"], key=lambda d: d["seq"])[:2]:
        s.release(rid["request_id"])
    for r in s.dispatch(now + 1):
        log.append(r.request_id)
    return log


def test_snapshot_restore_continues_exactly_like_the_original():
    for policy in (Policy.FAIR, Policy.FIFO):
        cfg = SchedulerConfig(policy=policy, max_active=3, max_active_per_tenant=2,
                              quantum_s=1.5, weights={"B": 2.0})
        original = Scheduler(cfg)
        _script(original, 0)
        _script(original, 1)
        restored = Scheduler.from_snapshot(cfg, json.loads(json.dumps(original.snapshot())))
        assert restored.snapshot() == original.snapshot()
        for step in (2, 3, 4):
            assert _script(restored, step) == _script(original, step)
        assert restored.snapshot() == original.snapshot()
        assert restored.stats(50.0) == original.stats(50.0)