import uuid

import httpx
import psycopg
import pytest
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from harness import metrics_store
from harness.activities import steps
from harness.activities.steps import extract_info, fetch_documents, generate_draft, publish_report, reconcile_publication
from harness.publisher import app as publisher
from harness.workflows.job import JobInput, JobWorkflow

def _db_ok(dsn):
    try:
        psycopg.connect(dsn, connect_timeout=2).close()
        return True
    except Exception:
        return False

pytestmark = pytest.mark.skipif(
    not (_db_ok(publisher.dsn()) and _db_ok(metrics_store.dsn())),
    reason="databases are not available")

async def test_every_attempt_is_logged(monkeypatch):
    metrics_store.ensure_schema()
    with psycopg.connect(publisher.dsn()) as conn:
        conn.execute(publisher.SCHEMA)
    monkeypatch.setattr(
        steps, "_http_client",
        lambda: httpx.AsyncClient(transport=httpx.ASGITransport(app=publisher.app),
                                  base_url="http://publisher", timeout=10))
    job_id = f"j-{uuid.uuid4().hex[:8]}"
    inp = JobInput(job_id=job_id, tenant_id="t1",
                   sim={"latency_s": 0, "fail_first_attempts": 1})
    async with await WorkflowEnvironment.start_time_skipping() as env:
        async with Worker(env.client, task_queue="log", workflows=[JobWorkflow],
                          activities=[fetch_documents, extract_info, generate_draft, publish_report, reconcile_publication]):
            res = await env.client.execute_workflow(
                JobWorkflow.run, inp, id=f"test-{uuid.uuid4()}", task_queue="log")
    assert res.state == "SUCCEEDED"
    by_step: dict[str, list] = {}
    for r in metrics_store.fetch_attempts(job_id):
        by_step.setdefault(r["step"], []).append((r["attempt"], r["outcome"]))
    for step in ("fetch_documents", "extract_info", "generate_draft", "publish_report"):
        assert by_step[step] == [(1, "transient_error"), (2, "success")]