import asyncio
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone

import pytest
from temporalio import activity
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from harness.activities.steps import StepInput
from harness.scheduler.dispatcher import DISPATCHER_ID, DispatcherConfig, DispatcherWorkflow, ensure_dispatcher
from harness.workflows.job import EventIn, JobInput, JobWorkflow

from fastapi import HTTPException
from harness.api.scheduling import admit_or_reject

# These tests use a local Temporal dev server (not the time-skipping test server): real time
# passes, and the dispatcher exchanges signals with the jobs exactly as in production.
TQ = "sched-test"
USAGE = {"prompt_tokens": 10, "completion_tokens": 5, "latency_s": 0.0, "simulated": True}


def deadline_in(seconds: float) -> str:
    return (datetime.now(timezone.utc) + timedelta(seconds=seconds)).isoformat()


def new_state(delay: float = 0.05, **delays: float) -> dict:
    return {"delay": delay, "delays": delays, "running": 0, "max_running": 0, "by_tenant": {},
            "max_by_tenant": {}, "calls_by_tenant": {}}


def tracked_mocks(state: dict):
    """Mock activities that record how many run at the same time, overall and per tenant."""
    @asynccontextmanager
    async def running(name: str, tenant: str):
        state["running"] += 1
        state["by_tenant"][tenant] = state["by_tenant"].get(tenant, 0) + 1
        state["max_running"] = max(state["max_running"], state["running"])
        state["max_by_tenant"][tenant] = max(state["max_by_tenant"].get(tenant, 0),
                                             state["by_tenant"][tenant])
        state["calls_by_tenant"][tenant] = state["calls_by_tenant"].get(tenant, 0) + 1
        try:
            await asyncio.sleep(state["delays"].get(name, state["delay"]))
            yield
        finally:
            state["running"] -= 1
            state["by_tenant"][tenant] -= 1

    @activity.defn(name="fetch_documents")
    async def fetch(inp: StepInput) -> list[dict]:
        async with running("fetch_documents", inp.tenant_id):
            return [{"doc_id": "d1", "title": "T", "text": "x"}]

    @activity.defn(name="extract_info")
    async def extract(inp: StepInput) -> dict:
        async with running("extract_info", inp.tenant_id):
            return {"facts": "f", **USAGE}

    @activity.defn(name="generate_draft")
    async def draft(inp: StepInput) -> dict:
        async with running("generate_draft", inp.tenant_id):
            return {"draft": "report", **USAGE}

    @activity.defn(name="publish_report")
    async def publish(inp: StepInput) -> dict:
        async with running("publish_report", inp.tenant_id):
            return {"publication_id": "pub-1", "duplicate": False}

    return [fetch, extract, draft, publish]


@asynccontextmanager
async def cluster(state: dict, **cfg):
    async with await WorkflowEnvironment.start_local() as env:
        async with Worker(env.client, task_queue=TQ, workflows=[JobWorkflow, DispatcherWorkflow],
                          activities=tracked_mocks(state)):
            await ensure_dispatcher(env.client, DispatcherConfig(**cfg), TQ)
            yield env.client


def sjob(name: str, tenant: str, **kw) -> JobInput:
    return JobInput(job_id=name, tenant_id=tenant, scheduled=True,
                    approval_mode=kw.pop("approval_mode", "never"), **kw)


async def start(client, inp: JobInput):
    return await client.start_workflow(
        JobWorkflow.run, inp, id=f"{inp.job_id}-{uuid.uuid4().hex[:6]}", task_queue=TQ)


async def wait_for_approval(handle) -> str:
    for _ in range(200):
        approval_id = await handle.query(JobWorkflow.get_approval)
        if approval_id:
            return approval_id
        await asyncio.sleep(0.05)
    raise AssertionError("approval request did not appear")


def approve(approval_id: str) -> EventIn:
    return EventIn(event_id="e1", type="approval_decision",
                   payload={"approval_id": approval_id, "decision": "approve", "comment": ""})


def cancel() -> EventIn:
    return EventIn(event_id="c1", type="cancel", payload={"reason": "user"})


async def test_global_concurrency_limit_is_respected():
    state = new_state(delay=0.3)
    async with cluster(state, max_active=2, max_active_per_tenant=None) as client:
        handles = [await start(client, sjob(f"g{i}", f"t{i % 3}")) for i in range(6)]
        results = [await asyncio.wait_for(h.result(), 60) for h in handles]
    assert all(r.state == "SUCCEEDED" for r in results)
    assert state["max_running"] == 2
    assert all(len(r.slot_waits) == 4 for r in results)     # one wait per step


async def test_per_tenant_concurrency_limit_is_respected():
    state = new_state(delay=0.3)
    async with cluster(state, max_active=4, max_active_per_tenant=1) as client:
        handles = [await start(client, sjob(f"p{i}", "A")) for i in range(3)]
        handles.append(await start(client, sjob("p9", "B")))
        results = [await asyncio.wait_for(h.result(), 60) for h in handles]
    assert all(r.state == "SUCCEEDED" for r in results)
    assert state["max_by_tenant"]["A"] == 1
    assert state["max_running"] == 2                         # one step of A and one of B at most


async def test_waiting_for_approval_holds_no_slot():
    state = new_state(delay=0.05)
    async with cluster(state, max_active=1, max_active_per_tenant=None) as client:
        waiting = await start(client, sjob("w1", "A", approval_mode="always"))
        approval_id = await wait_for_approval(waiting)
        other = await start(client, sjob("w2", "B"))
        res = await asyncio.wait_for(other.result(), 30)     # runs although "w1" is still open
        still_waiting = await waiting.query(JobWorkflow.get_state)
        ack = await waiting.execute_update(JobWorkflow.submit_event, approve(approval_id))
        done = await asyncio.wait_for(waiting.result(), 30)
    assert res.state == "SUCCEEDED" and still_waiting == "WAITING_EVENT"
    assert ack.outcome == "applied" and done.state == "SUCCEEDED"


async def test_job_times_out_while_queued_for_a_slot():
    state = new_state(delay=0.05, fetch_documents=3.0)
    async with cluster(state, max_active=1, max_active_per_tenant=None) as client:
        blocker = await start(client, sjob("b1", "A"))
        await asyncio.sleep(0.5)                              # "b1" owns the only slot
        late = await start(client, sjob("b2", "B", deadline_at=deadline_in(1.5)))
        res = await asyncio.wait_for(late.result(), 30)
        after = await start(client, sjob("b3", "C"))          # the slot was not leaked
        blocker_res = await asyncio.wait_for(blocker.result(), 60)
        after_res = await asyncio.wait_for(after.result(), 60)
    assert res.state == "TIMED_OUT" and res.reason == "deadline_exceeded"
    assert "queued" in res.detail
    assert state["calls_by_tenant"].get("B", 0) == 0
    assert blocker_res.state == "SUCCEEDED" and after_res.state == "SUCCEEDED"


async def test_cancel_while_queued_for_a_slot():
    state = new_state(delay=0.05, fetch_documents=3.0)
    async with cluster(state, max_active=1, max_active_per_tenant=None) as client:
        blocker = await start(client, sjob("c1", "A"))
        await asyncio.sleep(0.5)
        queued = await start(client, sjob("c2", "B"))
        await asyncio.sleep(0.3)
        ack = await queued.execute_update(JobWorkflow.submit_event, cancel())
        res = await asyncio.wait_for(queued.result(), 5)      # does not wait for the blocker
        after = await start(client, sjob("c3", "C"))
        blocker_res = await asyncio.wait_for(blocker.result(), 60)
        after_res = await asyncio.wait_for(after.result(), 60)
    assert ack.outcome == "applied" and res.state == "CANCELLED"
    assert state["calls_by_tenant"].get("B", 0) == 0
    assert blocker_res.state == "SUCCEEDED" and after_res.state == "SUCCEEDED"


@pytest.mark.parametrize("policy", ["fifo", "fair"])
async def test_quiet_tenant_finishes_earlier_under_the_fair_policy(policy):
    state = new_state(delay=0.15)
    async with cluster(state, policy=policy, max_active=1, max_active_per_tenant=None) as client:
        noisy = [await start(client, sjob(f"n{i}", "noisy")) for i in range(6)]
        await asyncio.sleep(0.4)
        quiet = await start(client, sjob("q0", "quiet"))

        async def finished(handle):
            await asyncio.wait_for(handle.result(), 90)
            return handle.id

        order = [await c for c in asyncio.as_completed([finished(h) for h in noisy + [quiet]])]
    rank = order.index(quiet.id)                               # 0 = finished first, 6 = last
    if policy == "fair":
        assert rank <= 2
    else:
        assert rank >= 4

async def test_admission_and_stats_queries_see_the_queue():
    state = new_state(delay=0.05, fetch_documents=3.0)
    async with cluster(state, max_active=1, max_active_per_tenant=None,
                       max_queued_per_tenant=1) as client:
        blocker = await start(client, sjob("a1", "A"))
        await asyncio.sleep(0.5)
        queued = await start(client, sjob("a2", "A"))
        await asyncio.sleep(0.5)
        with pytest.raises(HTTPException) as refused:
            await admit_or_reject(client, "A")                 # tenant A already has one queued step
        await admit_or_reject(client, "B")                      # other tenants are still admitted
        stats = await client.get_workflow_handle(DISPATCHER_ID).query(DispatcherWorkflow.get_stats)
        await asyncio.wait_for(blocker.result(), 60)
        await asyncio.wait_for(queued.result(), 60)
    assert refused.value.status_code == 429
    assert refused.value.detail["reason"] == "tenant_queue_full"
    assert stats["queued_by_tenant"] == {"A": 1} and stats["active"] == 1
    assert stats["policy"] == "fair"

async def test_dispatcher_survives_continue_as_new_with_its_queue_and_slots():
    state = new_state(delay=0.2)
    async with cluster(state, max_active=2, max_active_per_tenant=None,
                       max_history_events=60) as client:
        handles = [await start(client, sjob(f"k{i}", f"t{i % 3}")) for i in range(8)]
        results = [await asyncio.wait_for(h.result(), 90) for h in handles]
        dispatcher = client.get_workflow_handle(DISPATCHER_ID)
        for _ in range(100):
            stats = await dispatcher.query(DispatcherWorkflow.get_stats)
            if stats["active"] == 0 and stats["queued"] == 0:
                break
            await asyncio.sleep(0.1)
    assert all(r.state == "SUCCEEDED" for r in results)
    assert state["max_running"] <= 2                     # slots held across a transition stay counted
    assert stats["generation"] >= 2                      # the dispatcher really restarted
    assert sum(stats["granted_steps"].values()) == 32    # 8 jobs x 4 steps, counters survived
    assert stats["active"] == 0 and stats["queued"] == 0 and stats["grants_failed"] == 0