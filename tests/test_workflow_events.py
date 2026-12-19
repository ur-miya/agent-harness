import asyncio
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone, timedelta
import inspect
import time

import pytest
from temporalio import activity
from temporalio.client import WorkflowUpdateFailedError
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from harness.activities.steps import StepInput
from harness.workflows.job import EventIn, JobInput, JobWorkflow

USAGE = {"prompt_tokens": 10, "completion_tokens": 5, "latency_s": 0.0, "simulated": True}

def deadline_in(seconds: float) -> str:
    return (datetime.now(timezone.utc) + timedelta(seconds=seconds)).isoformat()


async def test_missing_approval_times_out_at_deadline():
    async with running(job(deadline_at=deadline_in(30))) as (handle, state):
        await wait_for_approval(handle)
        res = await handle.result()
    assert res.state == "TIMED_OUT" and res.reason == "deadline_exceeded"
    assert "approval" in res.detail
    assert "publish_report" not in state["calls"]
    assert res.deadline_overshoot_s >= 0


async def test_approval_before_deadline_still_succeeds():
    async with running(job(deadline_at=deadline_in(3600))) as (handle, state):
        approval_id = await wait_for_approval(handle)
        await handle.execute_update(JobWorkflow.submit_event, decision("e1", approval_id))
        res = await handle.result()
    assert res.state == "SUCCEEDED"


async def test_expired_deadline_stops_job_before_first_step():
    async with running(job(deadline_at=deadline_in(-5))) as (handle, state):
        res = await handle.result()
    assert res.state == "TIMED_OUT" and res.detail == "before fetch_documents"
    assert state["calls"] == {}


async def test_late_approval_after_timeout_cannot_change_terminal_state(capsys):
    async with running(job(deadline_at=deadline_in(30))) as (handle, state):
        approval_id = await wait_for_approval(handle)
        res = await handle.result()
        with pytest.raises(Exception) as exc:
            await handle.execute_update(
                JobWorkflow.submit_event, decision("e1", approval_id))
        again = await handle.result()
    print("late update error:", type(exc.value).__name__, "|", exc.value)
    assert res.state == "TIMED_OUT" and again.state == "TIMED_OUT"
    assert "publish_report" not in state["calls"]


async def test_deadline_is_checked_at_step_boundary():
    inp = job(approval_mode="never", deadline_at=deadline_in(30),
              sim={"inter_step_delay_s": 40})
    async with running(inp) as (handle, state):
        res = await handle.result()
    assert res.state == "TIMED_OUT" and res.detail == "before extract_info"
    assert state["calls"] == {"fetch_documents": 1}
    assert res.deadline_overshoot_s >= 0

def make_mocks(state: dict):
    def hit(name):
        state["calls"][name] = state["calls"].get(name, 0) + 1

    @activity.defn(name="fetch_documents")
    async def fetch(inp: StepInput) -> list[dict]:
        hit("fetch_documents")
        return [{"doc_id": "d1", "title": "T", "text": "x"}]

    @activity.defn(name="extract_info")
    async def extract(inp: StepInput) -> dict:
        hit("extract_info")
        return {"facts": "f", **USAGE}

    @activity.defn(name="generate_draft")
    async def draft(inp: StepInput) -> dict:
        hit("generate_draft")
        state["draft_payloads"].append(dict(inp.payload))
        n = state["calls"]["generate_draft"]
        await asyncio.sleep(state.get("draft_delay", 0))
        return {"draft": f"report v{n}", **USAGE, **state["draft_meta"]}

    @activity.defn(name="publish_report")
    async def publish(inp: StepInput) -> dict:
        hit("publish_report")
        await asyncio.sleep(state.get("publish_delay", 0))
        return {"publication_id": "pub-1", "duplicate": False}

    return [fetch, extract, draft, publish]


@asynccontextmanager
async def running(inp: JobInput, draft_meta: dict | None = None, **extra):
    state = {"calls": {}, "draft_payloads": [], "draft_meta": draft_meta or {}, **extra}
    async with await WorkflowEnvironment.start_time_skipping() as env:
        async with Worker(env.client, task_queue="t", workflows=[JobWorkflow],
                          activities=make_mocks(state)):
            handle = await env.client.start_workflow(
                JobWorkflow.run, inp, id=f"test-{uuid.uuid4()}", task_queue="t")
            yield handle, state


async def wait_for_approval(handle, previous: str = "") -> str:
    for _ in range(200):
        approval_id = await handle.query(JobWorkflow.get_approval)
        if approval_id and approval_id != previous:
            return approval_id
        await asyncio.sleep(0.05)
    raise AssertionError("approval request did not appear")


def decision(event_id, approval_id, verdict="approve", comment=""):
    return EventIn(event_id=event_id, type="approval_decision",
                   payload={"approval_id": approval_id, "decision": verdict,
                            "comment": comment})


def job(**kw):
    return JobInput(job_id="j1", tenant_id="t1", approval_mode=kw.pop("approval_mode", "always"),
                    **kw)


async def test_approval_on_time_continues_the_job():
    async with running(job()) as (handle, state):
        approval_id = await wait_for_approval(handle)
        assert await handle.query(JobWorkflow.get_state) == "WAITING_EVENT"
        ack = await handle.execute_update(JobWorkflow.submit_event, decision("e1", approval_id))
        assert ack.outcome == "applied"
        res = await handle.result()
    assert res.state == "SUCCEEDED" and res.publication_id == "pub-1"
    assert res.actions == ["call_tool", "request_approval", "finish"]
    assert state["calls"]["publish_report"] == 1


async def test_reject_triggers_revision_with_new_approval_id():
    async with running(job()) as (handle, state):
        first = await wait_for_approval(handle)
        await handle.execute_update(
            JobWorkflow.submit_event, decision("e1", first, "reject", "shorten"))
        second = await wait_for_approval(handle, previous=first)
        assert second != first and second.endswith(":appr:2")
        await handle.execute_update(JobWorkflow.submit_event, decision("e2", second))
        res = await handle.result()
    assert res.state == "SUCCEEDED" and res.revisions == 1
    assert res.report == "report v2"
    assert state["draft_payloads"][1]["reviewer_comment"] == "shorten"
    assert res.event_counts["applied"] == 2


async def test_duplicate_delivery_has_no_second_effect():
    inp = job(sim={"inter_step_delay_s": 0.5})
    async with running(inp) as (handle, state):
        approval_id = await wait_for_approval(handle)
        first = await handle.execute_update(
            JobWorkflow.submit_event, decision("e1", approval_id))
        second = await handle.execute_update(
            JobWorkflow.submit_event, decision("e1", approval_id))
        res = await handle.result()
    assert (first.outcome, second.outcome) == ("applied", "duplicate")
    assert res.state == "SUCCEEDED" and state["calls"]["publish_report"] == 1
    assert res.event_counts["duplicate"] == 1


async def test_stale_approval_id_is_ignored_then_correct_one_applies():
    async with running(job()) as (handle, state):
        approval_id = await wait_for_approval(handle)
        stale = await handle.execute_update(
            JobWorkflow.submit_event, decision("e0", "j1:appr:99"))
        assert stale.outcome == "stale"
        assert await handle.query(JobWorkflow.get_state) == "WAITING_EVENT"
        await handle.execute_update(JobWorkflow.submit_event, decision("e1", approval_id))
        res = await handle.result()
    assert res.state == "SUCCEEDED" and res.event_counts["stale"] == 1


async def test_revision_limit_fails_the_job():
    async with running(job(limits={"max_revisions": 1})) as (handle, state):
        first = await wait_for_approval(handle)
        await handle.execute_update(JobWorkflow.submit_event, decision("e1", first, "reject"))
        second = await wait_for_approval(handle, previous=first)
        await handle.execute_update(JobWorkflow.submit_event, decision("e2", second, "reject"))
        res = await handle.result()
    assert res.state == "FAILED" and res.reason == "revision_limit_exceeded"
    assert state["calls"]["generate_draft"] == 2
    assert "publish_report" not in state["calls"]


async def test_auto_mode_waits_for_truncated_draft():
    inp = job(approval_mode="auto")
    async with running(inp, draft_meta={"finish_reason": "length"}) as (handle, state):
        approval_id = await wait_for_approval(handle)
        await handle.execute_update(JobWorkflow.submit_event, decision("e1", approval_id))
        res = await handle.result()
    assert res.state == "SUCCEEDED" and res.actions[1] == "request_approval"


async def test_auto_mode_finishes_without_waiting_for_normal_draft():
    inp = job(approval_mode="auto")
    async with running(inp, draft_meta={"finish_reason": "stop"}) as (handle, state):
        res = await handle.result()
    assert res.state == "SUCCEEDED" and res.actions == ["call_tool", "finish"]


async def test_unknown_approval_mode_fails_with_invalid_agent_action():
    async with running(job(approval_mode="sometimes")) as (handle, state):
        res = await handle.result()
    assert res.state == "FAILED" and res.reason == "invalid_agent_action"


async def test_validator_rejects_malformed_event():
    async with running(job()) as (handle, state):
        await wait_for_approval(handle)
        with pytest.raises(WorkflowUpdateFailedError):
            await handle.execute_update(
                JobWorkflow.submit_event, EventIn(event_id="e1", type="pause"))
        counts_before_approval = await handle.query(JobWorkflow.get_state)
        assert counts_before_approval == "WAITING_EVENT"
        await handle.cancel()

async def test_latency_is_recorded_for_applied_decision():
    async with running(job()) as (handle, state):
        approval_id = await wait_for_approval(handle)
        ev = decision("e1", approval_id)
        ev.received_at = datetime.now(timezone.utc).isoformat()
        await handle.execute_update(JobWorkflow.submit_event, ev)
        res = await handle.result()
    assert len(res.event_latencies) == 1
    assert res.event_latencies[0]["event"] == "approval_decision"
    assert isinstance(res.event_latencies[0]["latency_s"], float)


async def test_waiting_state_survives_worker_restart():
    state = {"calls": {}, "draft_payloads": [], "draft_meta": {}}
    async with await WorkflowEnvironment.start_local() as env:
        async with Worker(env.client, task_queue="t", workflows=[JobWorkflow],
                          activities=make_mocks(state), max_cached_workflows=0):
            handle = await env.client.start_workflow(
                JobWorkflow.run, job(), id=f"test-{uuid.uuid4()}", task_queue="t")
            approval_id = await wait_for_approval(handle)
        async with Worker(env.client, task_queue="t", workflows=[JobWorkflow],
                          activities=make_mocks(state), max_cached_workflows=0):
            patience = timedelta(seconds=60)
            assert await handle.query(JobWorkflow.get_approval,
                                      rpc_timeout=patience) == approval_id
            assert await handle.query(JobWorkflow.get_state,
                                      rpc_timeout=patience) == "WAITING_EVENT"
            ack = await handle.execute_update(
                JobWorkflow.submit_event, decision("e1", approval_id), rpc_timeout=patience)
            res = await asyncio.wait_for(handle.result(), 30)
    assert ack.outcome == "applied" and res.state == "SUCCEEDED"
    assert state["calls"]["generate_draft"] == 1 and state["calls"]["fetch_documents"] == 1

async def test_deadline_survives_worker_restart():
    state = {"calls": {}, "draft_payloads": [], "draft_meta": {}}
    async with await WorkflowEnvironment.start_local() as env:
        async with Worker(env.client, task_queue="t", workflows=[JobWorkflow],
                          activities=make_mocks(state), max_cached_workflows=0):
            handle = await env.client.start_workflow(
                JobWorkflow.run, job(deadline_at=deadline_in(5)),
                id=f"test-{uuid.uuid4()}", task_queue="t")
            await wait_for_approval(handle)
        await asyncio.sleep(6)   # the deadline passes while no worker is running
        async with Worker(env.client, task_queue="t", workflows=[JobWorkflow],
                          activities=make_mocks(state), max_cached_workflows=0):
            res = await asyncio.wait_for(handle.result(), 30)
    assert res.state == "TIMED_OUT" and res.reason == "deadline_exceeded"
    assert "approval" in res.detail and res.deadline_overshoot_s >= 0.5
    assert "publish_report" not in state["calls"]
    assert state["calls"]["fetch_documents"] == 1 and state["calls"]["generate_draft"] == 1

async def wait_until(check, timeout: float = 10.0):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        value = check()
        if inspect.isawaitable(value):
            value = await value
        if value:
            return
        await asyncio.sleep(0.05)
    raise AssertionError("condition not reached in time")


async def in_state(handle, name: str) -> bool:
    return await handle.query(JobWorkflow.get_state) == name


def cancel_event(event_id: str = "c1", reason: str = "user") -> EventIn:
    return EventIn(event_id=event_id, type="cancel", payload={"reason": reason},
                   received_at=datetime.now(timezone.utc).isoformat())


async def test_cancel_while_waiting_for_approval():
    async with running(job()) as (handle, state):
        await wait_for_approval(handle)
        ack = await handle.execute_update(JobWorkflow.submit_event, cancel_event())
        res = await handle.result()
    assert ack.outcome == "applied"
    assert res.state == "CANCELLED" and res.reason == "cancel_requested"
    assert res.cancel_effect == "cancelled" and "publish_report" not in state["calls"]
    assert res.event_latencies[-1]["event"] == "cancel"


async def test_cancel_while_queued():
    async with running(job(approval_mode="never", hold_in_queue=True)) as (handle, state):
        await wait_until(lambda: in_state(handle, "QUEUED"))
        await handle.execute_update(JobWorkflow.submit_event, cancel_event())
        res = await handle.result()
    assert res.state == "CANCELLED" and "queued" in res.detail
    assert state["calls"] == {}


async def test_grant_slot_releases_a_queued_job():
    async with running(job(approval_mode="never", hold_in_queue=True)) as (handle, state):
        await wait_until(lambda: in_state(handle, "QUEUED"))
        await handle.signal(JobWorkflow.grant_slot)
        res = await handle.result()
    assert res.state == "SUCCEEDED"


async def test_queued_job_times_out_at_deadline():
    inp = job(approval_mode="never", hold_in_queue=True, deadline_at=deadline_in(30))
    async with running(inp) as (handle, state):
        await wait_until(lambda: in_state(handle, "QUEUED"))
        res = await handle.result()
    assert res.state == "TIMED_OUT" and res.detail == "while queued"
    assert state["calls"] == {}


async def test_cancel_between_steps_stops_new_steps():
    inp = job(approval_mode="never", sim={"inter_step_delay_s": 40})
    async with running(inp) as (handle, state):
        await wait_until(lambda: state["calls"].get("fetch_documents") == 1)
        await handle.execute_update(JobWorkflow.submit_event, cancel_event())
        res = await handle.result()
    assert res.state == "CANCELLED" and res.detail.startswith("before extract_info")
    assert state["calls"] == {"fetch_documents": 1}


async def test_cancel_during_step_discards_the_late_result():
    async with running(job(approval_mode="never"), draft_delay=1.0) as (handle, state):
        await wait_until(lambda: state["calls"].get("generate_draft") == 1)
        await handle.execute_update(JobWorkflow.submit_event, cancel_event())
        res = await handle.result()
    assert res.state == "CANCELLED" and res.detail.startswith("before publish_report")
    assert res.late_results_discarded == 1 and res.report == ""
    assert "publish_report" not in state["calls"]


async def test_publication_completed_before_cancel_is_not_rolled_back():
    async with running(job(approval_mode="never"), publish_delay=1.0) as (handle, state):
        await wait_until(lambda: state["calls"].get("publish_report") == 1)
        ack = await handle.execute_update(JobWorkflow.submit_event, cancel_event())
        res = await handle.result()
    assert ack.outcome == "applied"
    assert res.state == "SUCCEEDED" and res.cancel_effect == "ignored_publication_completed"
    assert state["calls"]["publish_report"] == 1


@pytest.mark.parametrize("order", ["approve_first", "cancel_first"])
async def test_simultaneous_approval_and_cancel_leave_one_consistent_outcome(order):
    inp = job(sim={"inter_step_delay_s": 0.3})
    async with running(inp) as (handle, state):
        approval_id = await wait_for_approval(handle)
        approve = handle.execute_update(
            JobWorkflow.submit_event, decision("a1", approval_id))
        cancel = handle.execute_update(JobWorkflow.submit_event, cancel_event("c1"))
        pair = (approve, cancel) if order == "approve_first" else (cancel, approve)
        acks = await asyncio.gather(*pair, return_exceptions=True)
        res = await handle.result()
    delivered = [a for a in acks if not isinstance(a, Exception)]
    assert res.state in {"CANCELLED", "SUCCEEDED"}
    if res.state == "CANCELLED":
        assert "publish_report" not in state["calls"]
    else:
        assert state["calls"]["publish_report"] == 1
    assert sum(res.event_counts.values()) == len(delivered)

