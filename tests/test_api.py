import asyncio
import time
import uuid
from contextlib import asynccontextmanager

import httpx
from httpx import ASGITransport
from prometheus_client import REGISTRY
from temporalio import activity
from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from harness.activities.steps import StepInput
from harness.api.app import app
from harness.config import TASK_QUEUE
from harness.workflows.job import JobWorkflow

USAGE = {"prompt_tokens": 10, "completion_tokens": 5, "latency_s": 0.0, "simulated": True}


def make_mocks():
    @activity.defn(name="fetch_documents")
    async def fetch(inp: StepInput) -> list[dict]:
        return [{"doc_id": "d1", "title": "T", "text": "x"}]

    @activity.defn(name="extract_info")
    async def extract(inp: StepInput) -> dict:
        return {"facts": "f", **USAGE}

    @activity.defn(name="generate_draft")
    async def draft(inp: StepInput) -> dict:
        return {"draft": "report", **USAGE}

    @activity.defn(name="publish_report")
    async def publish(inp: StepInput) -> dict:
        return {"publication_id": "pub-1", "duplicate": False}

    return [fetch, extract, draft, publish]


@asynccontextmanager
async def api():
    async with await WorkflowEnvironment.start_time_skipping() as env:
        async with Worker(env.client, task_queue=TASK_QUEUE, workflows=[JobWorkflow],
                          activities=make_mocks()):
            app.state.temporal = env.client
            transport = ASGITransport(app=app)
            async with httpx.AsyncClient(transport=transport, base_url="http://test") as http:
                yield http


def sample(name: str, labels: dict | None = None) -> float:
    return REGISTRY.get_sample_value(name, labels or {}) or 0.0


async def create(http, **params) -> str:
    body = {"tenant_id": "t1", "idempotency_key": str(uuid.uuid4()),
            "deadline_seconds": 3600, "params": params}
    r = await http.post("/jobs", json=body)
    assert r.status_code == 201, r.text
    return r.json()["job_id"]


async def wait_view(http, job_id: str, check, timeout: float = 10.0) -> dict:
    end = time.monotonic() + timeout
    view = {}
    while time.monotonic() < end:
        view = (await http.get(f"/jobs/{job_id}")).json()
        if check(view):
            return view
        await asyncio.sleep(0.05)
    raise AssertionError(f"view condition not reached: {view}")


def waiting(view: dict) -> bool:
    return view.get("status") == "WAITING_EVENT" and bool(view.get("approval_id"))


def approval_event(job_id: str, event_id: str, approval_id: str, decision: str = "approve"):
    return {"event_id": event_id, "job_id": job_id, "type": "approval_decision",
            "payload": {"approval_id": approval_id, "decision": decision}}


async def test_approval_over_http_completes_the_job():
    async with api() as http:
        job_id = await create(http, approval_mode="always")
        view = await wait_view(http, job_id, waiting)
        r = await http.post(f"/jobs/{job_id}/events",
                            json=approval_event(job_id, "e1", view["approval_id"]))
        assert r.status_code == 200 and r.json()["outcome"] == "applied"
        final = await wait_view(http, job_id, lambda v: v["status"] == "SUCCEEDED")
    assert final["event_counts"]["applied"] == 1 and final["revisions"] == 0


async def test_duplicate_event_over_http_is_reported_as_duplicate():
    before = sample("harness_events_total",
                    {"type": "approval_decision", "outcome": "duplicate"})
    async with api() as http:
        job_id = await create(http, approval_mode="always",
                              sim={"inter_step_delay_s": 0.5})
        view = await wait_view(http, job_id, waiting)
        payload = approval_event(job_id, "e1", view["approval_id"])
        first = await http.post(f"/jobs/{job_id}/events", json=payload)
        second = await http.post(f"/jobs/{job_id}/events", json=payload)
    assert (first.json()["outcome"], second.json()["outcome"]) == ("applied", "duplicate")
    assert second.status_code == 200
    after = sample("harness_events_total",
                   {"type": "approval_decision", "outcome": "duplicate"})
    assert after - before == 1


async def test_event_for_a_finished_job_returns_409_late():
    before = sample("harness_events_total", {"type": "approval_decision", "outcome": "late"})
    async with api() as http:
        job_id = await create(http, approval_mode="always")
        view = await wait_view(http, job_id, waiting)
        await http.post(f"/jobs/{job_id}/events",
                        json=approval_event(job_id, "e1", view["approval_id"]))
        await wait_view(http, job_id, lambda v: v["status"] == "SUCCEEDED")
        r = await http.post(f"/jobs/{job_id}/events",
                            json=approval_event(job_id, "e2", view["approval_id"]))
    assert r.status_code == 409
    assert r.json()["outcome"] == "late" and r.json()["state"] == "SUCCEEDED"
    after = sample("harness_events_total", {"type": "approval_decision", "outcome": "late"})
    assert after - before == 1


async def test_cancel_endpoint_cancels_a_waiting_job():
    async with api() as http:
        job_id = await create(http, approval_mode="always")
        await wait_view(http, job_id, waiting)
        r = await http.post(f"/jobs/{job_id}/cancel", json={"reason": "test"})
        assert r.status_code == 200 and r.json()["outcome"] == "applied"
        final = await wait_view(http, job_id, lambda v: v["status"] == "CANCELLED")
        again = await http.post(f"/jobs/{job_id}/cancel")
    assert final["cancel_effect"] == "cancelled" and final["reason"] == "cancel_requested"
    assert again.status_code == 409 and again.json()["outcome"] == "late"


async def test_job_id_mismatch_is_rejected():
    async with api() as http:
        job_id = await create(http, approval_mode="always")
        r = await http.post(f"/jobs/{job_id}/events",
                            json=approval_event("other-job", "e1", "x"))
    assert r.status_code == 422


async def test_invalid_event_payload_is_rejected_and_counted():
    before = sample("harness_events_invalid_total")
    async with api() as http:
        job_id = await create(http, approval_mode="always")
        bad = {"event_id": "e1", "job_id": job_id, "type": "approval_decision",
               "payload": {"decision": "approve"}}
        r = await http.post(f"/jobs/{job_id}/events", json=bad)
    assert r.status_code == 422
    assert sample("harness_events_invalid_total") - before == 1


async def test_event_for_unknown_job_returns_404():
    async with api() as http:
        r = await http.post("/jobs/job-unknown/events",
                            json=approval_event("job-unknown", "e1", "x"))
    assert r.status_code == 404


async def test_invalid_approval_mode_is_rejected_at_creation():
    async with api() as http:
        body = {"tenant_id": "t1", "idempotency_key": "k1",
                "params": {"approval_mode": "sometimes"}}
        r = await http.post("/jobs", json=body)
    assert r.status_code == 422

async def test_repeated_create_with_same_key_returns_the_same_job():
    async with api() as http:
        body = {"tenant_id": "t1", "idempotency_key": "same-key-1",
                "deadline_seconds": 3600, "params": {"approval_mode": "always"}}
        r1 = await http.post("/jobs", json=body)
        r2 = await http.post("/jobs", json=body)
        assert r1.status_code == 201, r1.text
        assert r2.status_code in (200, 201), r2.text
        assert r1.json()["job_id"] == r2.json()["job_id"]

        other = dict(body, tenant_id="t2")
        r3 = await http.post("/jobs", json=other)
        assert r3.json()["job_id"] != r1.json()["job_id"]

        await http.post(f"/jobs/{r1.json()['job_id']}/cancel", json={})