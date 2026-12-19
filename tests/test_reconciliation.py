import dataclasses
import uuid

import httpx
import psycopg
import pytest
from temporalio.testing import ActivityEnvironment, WorkflowEnvironment
from temporalio.worker import Worker

from harness.activities import steps
from harness.activities.steps import (
    StepInput, extract_info, fetch_documents, generate_draft, publish_report,
    reconcile_publication,
)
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
    with psycopg.connect(publisher.dsn()) as conn:
        pubs = conn.execute(
            "SELECT count(*) FROM publications WHERE job_id = %s", (job_id,)).fetchone()[0]
        reqs = conn.execute(
            "SELECT count(*) FROM publication_requests WHERE idempotency_key = %s",
            (f"{job_id}:publish",)).fetchone()[0]
    return pubs, reqs

async def run_workflow(job_id: str, sim: dict):
    inp = JobInput(job_id=job_id, tenant_id="t1", sim={"latency_s": 0, **sim})
    async with await WorkflowEnvironment.start_time_skipping() as env:
        async with Worker(
            env.client, task_queue="int", workflows=[JobWorkflow],
            activities=[fetch_documents, extract_info, generate_draft, publish_report,
                        reconcile_publication],
        ):
            return await env.client.execute_workflow(
                JobWorkflow.run, inp, id=f"test-{uuid.uuid4()}", task_queue="int")

async def test_reconcile_activity_not_found_then_found():
    job_id = f"j-{uuid.uuid4().hex[:8]}"
    inp = StepInput(job_id=job_id, tenant_id="t1", sim={"latency_s": 0},
                    payload={"report": "r"})
    env = ActivityEnvironment()
    env.info = dataclasses.replace(env.info, attempt=1)
    assert (await env.run(reconcile_publication, inp)) == {"found": False}
    await env.run(publish_report, inp)
    res = await env.run(reconcile_publication, inp)
    assert res["found"] is True and res["publication_id"]

async def test_all_acks_lost_is_resolved_by_reconciliation():
    job_id = f"j-{uuid.uuid4().hex[:8]}"
    res = await run_workflow(job_id, {"lost_ack_first_attempts": 5})
    assert res.state == "SUCCEEDED" and res.reconciled is True
    assert res.publication_id
    assert counts(job_id) == (1, 5)

async def test_publisher_outage_is_confirmed_as_not_committed():
    job_id = f"j-{uuid.uuid4().hex[:8]}"
    res = await run_workflow(job_id, {"publish_fail_first_attempts": 5})
    assert res.state == "FAILED" and res.reason == "retries_exhausted"
    assert "not committed" in res.detail
    assert counts(job_id) == (0, 0)

async def test_unavailable_reconciliation_leaves_outcome_unknown():
    job_id = f"j-{uuid.uuid4().hex[:8]}"
    res = await run_workflow(job_id, {"lost_ack_first_attempts": 5,
                                      "reconcile_fail_first_attempts": 3})
    assert res.state == "FAILED" and res.reason == "publication_outcome_unknown"
    assert counts(job_id) == (1, 5)