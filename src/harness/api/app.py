from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone

from fastapi import FastAPI, HTTPException, Request, Response
from pydantic import ValidationError
from temporalio.client import Client, WorkflowExecutionStatus
from temporalio.common import WorkflowIDReusePolicy
from temporalio.exceptions import WorkflowAlreadyStartedError
from temporalio.service import RPCError, RPCStatusCode

from harness.config import TASK_QUEUE, TEMPORAL_ADDRESS
from harness.ids import make_job_id
from harness.logging_setup import configure_logging, get_logger
from harness.models import Event, JobCreate
from harness.sim.params import SimParams
from harness.workflows.job import JobInput, JobResult, JobWorkflow
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from harness import metrics

STATUS_MAP = {
    WorkflowExecutionStatus.RUNNING: "RUNNING",
    WorkflowExecutionStatus.COMPLETED: "SUCCEEDED",
    WorkflowExecutionStatus.FAILED: "FAILED",
    WorkflowExecutionStatus.CANCELED: "CANCELLED",
    WorkflowExecutionStatus.TERMINATED: "FAILED",
    WorkflowExecutionStatus.TIMED_OUT: "TIMED_OUT",
}

@asynccontextmanager
async def lifespan(app: FastAPI):
    configure_logging()
    app.state.temporal = await Client.connect(TEMPORAL_ADDRESS)
    yield

app = FastAPI(title="Agent harness", lifespan=lifespan)

async def job_view(client: Client, job_id: str) -> dict:
    handle = client.get_workflow_handle(job_id, result_type=JobResult)
    try:
        desc = await handle.describe()
    except RPCError as e:
        if e.status == RPCStatusCode.NOT_FOUND:
            raise HTTPException(status_code=404, detail="job not found")
        raise
    memo = await desc.memo()
    view = {"job_id": job_id, "status": STATUS_MAP.get(desc.status, "RUNNING"), **memo}
    if desc.status == WorkflowExecutionStatus.COMPLETED:
        res = await handle.result()
        view.update(status=res.state, reason=res.reason, detail=res.detail,
                    publication_id=res.publication_id, steps=res.steps,
                    llm_calls=res.llm_calls, total_tokens=res.total_tokens,
                    actions=res.actions)
    elif desc.status == WorkflowExecutionStatus.RUNNING:
        try:
            view["status"] = await handle.query(
                JobWorkflow.get_state, rpc_timeout=timedelta(seconds=2))
        except Exception:
            view["status"] = "RUNNING"
    return view

@app.post("/jobs", status_code=201)
async def create_job(body: JobCreate, request: Request, response: Response):
    client: Client = request.app.state.temporal
    mode = body.params.get("mode", "sim")
    if mode not in ("sim", "real"):
        raise HTTPException(422, "params.mode must be 'sim' or 'real'")
    sim = body.params.get("sim", {})
    try:
        SimParams(**sim)
    except (ValidationError, TypeError) as e:
        raise HTTPException(422, f"invalid params.sim: {e}")

    job_id = make_job_id(body.tenant_id, body.idempotency_key)
    log = get_logger(job_id=job_id, tenant_id=body.tenant_id)
    now = datetime.now(timezone.utc)
    deadline_at = (now + timedelta(seconds=body.deadline_seconds)).isoformat()
    memo = {
        "tenant_id": body.tenant_id,
        "idempotency_key": body.idempotency_key,
        "priority": body.priority,
        "created_at": now.isoformat(),
        "deadline_at": deadline_at,
    }
    job_input = JobInput(
        job_id=job_id, tenant_id=body.tenant_id, mode=mode, sim=sim,
        limits=body.limits.model_dump(), priority=body.priority, deadline_at=deadline_at,
    )
    try:
        await client.start_workflow(
            JobWorkflow.run, job_input,
            id=job_id, task_queue=TASK_QUEUE, memo=memo,
            id_reuse_policy=WorkflowIDReusePolicy.REJECT_DUPLICATE,
        )
    except WorkflowAlreadyStartedError:
        metrics.JOBS_DUPLICATE_CREATES.inc()
        log.info("job_create_duplicate")
        metrics.JOBS_CREATED.labels(body.tenant_id).inc()
        response.status_code = 200
        return {**await job_view(client, job_id), "created": False}
    log.info("job_created", mode=mode, priority=body.priority, deadline_at=deadline_at)
    return {**await job_view(client, job_id), "created": True}

@app.get("/jobs/{job_id}")
async def get_job(job_id: str, request: Request):
    return await job_view(request.app.state.temporal, job_id)

@app.post("/jobs/{job_id}/events", status_code=501)
async def post_event(job_id: str, event: Event):
    get_logger(job_id=job_id, event_id=event.event_id).info("event_not_implemented")
    return {"detail": "implemented on day 4"}

@app.post("/jobs/{job_id}/cancel", status_code=501)
async def cancel_job(job_id: str):
    get_logger(job_id=job_id).info("cancel_not_implemented")
    return {"detail": "implemented on day 4"}

@app.get("/metrics")
def metrics_endpoint():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)