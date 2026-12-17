import uuid
import pytest
from temporalio import activity
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker
from harness.workflows.job import JobWorkflow

@activity.defn(name="ping")
async def ping_mock(x: str) -> str:
    return f"mock:{x}"

async def test_job_workflow_returns_activity_result():
    async with await WorkflowEnvironment.start_time_skipping() as env:
        async with Worker(
            env.client,
            task_queue="test-queue",
            workflows=[JobWorkflow],
            activities=[ping_mock],
        ):
            result = await env.client.execute_workflow(
                JobWorkflow.run,
                "job-1",
                id=f"test-{uuid.uuid4()}",
                task_queue="test-queue",
            )
    assert result == "mock:job-1"