import uuid

from temporalio import activity
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from harness.activities.steps import StepInput
from harness.errors import PermanentError, TransientError
from harness.workflows.job import JobInput, JobWorkflow

import pytest
from temporalio.worker import Replayer

USAGE = {"prompt_tokens": 10, "completion_tokens": 5, "latency_s": 0.0, "simulated": True}

def build_mocks(calls: dict, failures: dict):
    def hit(name):
        calls[name] = calls.get(name, 0) + 1
        exc = failures.get(name)
        if exc:
            raise exc(f"mock failure in {name}")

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
        return {"draft": "report", **USAGE}

    @activity.defn(name="publish_report")
    async def publish(inp: StepInput) -> dict:
        hit("publish_report")
        return {"publication_id": "pub-1", "duplicate": False}

    return [fetch, extract, draft, publish]

async def run_job(failures=None, limits=None):
    calls: dict = {}
    async with await WorkflowEnvironment.start_time_skipping() as env:
        async with Worker(env.client, task_queue="t", workflows=[JobWorkflow],
                          activities=build_mocks(calls, failures or {})):
            result = await env.client.execute_workflow(
                JobWorkflow.run,
                JobInput(job_id="j1", tenant_id="t1", limits=limits or {}),
                id=f"test-{uuid.uuid4()}", task_queue="t",
            )
    return result, calls

async def test_happy_path():
    res, calls = await run_job()
    assert res.state == "SUCCEEDED" and res.publication_id == "pub-1"
    assert (res.steps, res.llm_calls, res.total_tokens) == (4, 2, 30)
    assert res.actions == ["call_tool", "finish"]

async def test_permanent_error_fails_without_retry():
    res, calls = await run_job(failures={"generate_draft": PermanentError})
    assert res.state == "FAILED" and res.reason == "permanent_error"
    assert calls["generate_draft"] == 1 and "publish_report" not in calls

async def test_transient_error_is_bounded_then_fails():
    res, calls = await run_job(failures={"fetch_documents": TransientError})
    assert res.state == "FAILED" and res.reason == "retries_exhausted"
    assert calls["fetch_documents"] == 4

async def test_step_limit_stops_the_job():
    res, calls = await run_job(limits={"max_steps": 2})
    assert res.state == "FAILED" and res.reason == "step_limit_exceeded"
    assert "generate_draft" not in calls

@pytest.mark.parametrize("failures", [{}, {"extract_info": PermanentError}])
async def test_recorded_history_replays_without_nondeterminism(failures):
    calls: dict = {}
    async with await WorkflowEnvironment.start_time_skipping() as env:
        async with Worker(env.client, task_queue="t", workflows=[JobWorkflow],
                          activities=build_mocks(calls, failures)):
            handle = await env.client.start_workflow(
                JobWorkflow.run,
                JobInput(job_id="j1", tenant_id="t1", limits={}),
                id=f"replay-{uuid.uuid4()}", task_queue="t",
            )
            await handle.result()
            history = await handle.fetch_history()
    await Replayer(workflows=[JobWorkflow]).replay_workflow(history)