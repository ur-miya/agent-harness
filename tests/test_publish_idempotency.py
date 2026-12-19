import dataclasses
import uuid

import httpx
import psycopg
import pytest
from temporalio.testing import ActivityEnvironment, WorkflowEnvironment
from temporalio.worker import Worker

from harness.activities import steps
from harness.activities.steps import (
    StepInput, extract_info, fetch_documents, generate_draft, publish_report,reconcile_publication
)
from harness.errors import PermanentError, TransientError
from harness.publisher import app as publisher
from harness.workflows.job import JobInput, JobWorkflow

try:
    psycopg.connect(publisher.dsn(), connect_timeout=2).close()
    DB_OK = True
except Exception:
    DB_OK = False

pytestmark = pytest.mark.skipif(not DB_OK, reason="publisher database is not available")

@pytest.fixture(autouse=True)
def in_process_publisher(monkeypatch):
    with psycopg.connect(publisher.dsn()) as conn:
        conn.execute(publisher.SCHEMA)
    monkeypatch.setattr(
        steps, "_http_client",
        lambda: httpx.AsyncClient(
            transport=httpx.ASGITransport(app=publisher.app),
            base_url="http://publisher", timeout=10),
    )
    monkeypatch.setenv("PUBLISHER_ALLOW_CHAOS", "1")

def counts(job_id: str) -> tuple[int, int]:
    """(logical publications, publisher requests) for a job."""
    with psycopg.connect(publisher.dsn()) as conn:
        pubs = conn.execute(
            "SELECT count(*) FROM publications WHERE job_id = %s", (job_id,)).fetchone()[0]
        reqs = conn.execute(
            "SELECT count(*) FROM publication_requests WHERE idempotency_key = %s",
            (f"{job_id}:publish",)).fetchone()[0]
    return pubs, reqs

async def run_activity(fn, inp, attempt):
    env = ActivityEnvironment()
    env.info = dataclasses.replace(env.info, attempt=attempt)
    return await env.run(fn, inp)

def publish_input(job_id, sim=None, report="r"):
    return StepInput(job_id=job_id, tenant_id="t1",
                     sim={"latency_s": 0, **(sim or {})}, payload={"report": report})

async def test_lost_ack_then_retry_creates_no_duplicate():
    job_id = f"j-{uuid.uuid4().hex[:8]}"
    inp = publish_input(job_id, {"lost_ack_first_attempts": 1})
    with pytest.raises(TransientError):
        await run_activity(publish_report, inp, attempt=1)
    assert counts(job_id) == (1, 1)          # the effect happened despite the error
    res = await run_activity(publish_report, inp, attempt=2)
    assert res["duplicate"] is True
    assert counts(job_id) == (1, 2)          # still one logical publication

async def test_key_reuse_with_different_report_is_permanent():
    job_id = f"j-{uuid.uuid4().hex[:8]}"
    await run_activity(publish_report, publish_input(job_id, report="r1"), attempt=1)
    with pytest.raises(PermanentError):
        await run_activity(publish_report, publish_input(job_id, report="r2"), attempt=1)

async def test_workflow_with_repeated_lost_acks_has_one_logical_publication():
    job_id = f"j-{uuid.uuid4().hex[:8]}"
    inp = JobInput(job_id=job_id, tenant_id="t1",
                   sim={"latency_s": 0, "lost_ack_first_attempts": 2})
    async with await WorkflowEnvironment.start_time_skipping() as env:
        async with Worker(
            env.client, task_queue="int", workflows=[JobWorkflow],
            activities=[fetch_documents, extract_info, generate_draft, publish_report, reconcile_publication],
        ):
            res = await env.client.execute_workflow(
                JobWorkflow.run, inp, id=f"test-{uuid.uuid4()}", task_queue="int")
    assert res.state == "SUCCEEDED"
    assert counts(job_id) == (1, 3)          # 2 lost acks + 1 absorbed duplicate