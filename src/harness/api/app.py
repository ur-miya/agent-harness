import asyncio
import time
from contextlib import asynccontextmanager
from dataclasses import asdict
from datetime import datetime, timedelta, timezone

from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.exception_handlers import request_validation_exception_handler
from fastapi.exceptions import RequestValidationError
from pydantic import BaseModel, ValidationError
from temporalio.client import (
    Client, WorkflowExecutionStatus, WorkflowUpdateFailedError,
    WorkflowUpdateRPCTimeoutOrCancelledError,
)
from temporalio.common import WorkflowIDReusePolicy
from temporalio.exceptions import WorkflowAlreadyStartedError
from temporalio.service import RPCError, RPCStatusCode

from harness.agent_policy import APPROVAL_MODES
from harness.config import EVENT_RPC_TIMEOUT_S, TASK_QUEUE, TEMPORAL_ADDRESS
from harness.ids import make_job_id
from harness.logging_setup import configure_logging, get_logger
from harness.models import Event, JobCreate
from harness.models import TERMINAL_STATES
from harness.sim.params import SimParams
from harness.workflows.job import EventIn, JobInput, JobResult, JobWorkflow
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from harness import metrics

import contextlib
import os
from harness.api.scheduling import (
    admit_or_reject, dispatcher_config_from_env, poll_scheduler_metrics, AdmissionGate)
from harness.scheduler.dispatcher import ensure_dispatcher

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
    app.state.gate = AdmissionGate()
    app.state.temporal = await Client.connect(TEMPORAL_ADDRESS)
    poller = None
    if os.getenv("SCHEDULER_ENABLED", "1") == "1":
        try:
            await ensure_dispatcher(app.state.temporal, dispatcher_config_from_env(), TASK_QUEUE)
        except Exception as e:
            get_logger().warning("dispatcher_start_failed", error=str(e))
        poller = asyncio.create_task(poll_scheduler_metrics(app.state.temporal, gate=app.state.gate))
    try:
        yield
    finally:
        if poller is not None:
            poller.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await poller


app = FastAPI(title="Agent harness", lifespan=lifespan)


@app.exception_handler(RequestValidationError)
async def validation_handler(request: Request, exc: RequestValidationError):
    if request.url.path.endswith("/events"):
        metrics.EVENTS_INVALID.inc()
    return await request_validation_exception_handler(request, exc)

TERMINAL_VALUES = {s.value for s in TERMINAL_STATES}


def result_fields(res: JobResult) -> dict:
    return dict(status=res.state, reason=res.reason, detail=res.detail,
                publication_id=res.publication_id, steps=res.steps,
                llm_calls=res.llm_calls, total_tokens=res.total_tokens,
                actions=res.actions, revisions=res.revisions,
                event_counts=res.event_counts, event_latencies=res.event_latencies,
                deadline_overshoot_s=res.deadline_overshoot_s,
                cancel_effect=res.cancel_effect,
                late_results_discarded=res.late_results_discarded,
                slot_wait_s=res.slot_wait_s, slot_waits=res.slot_waits)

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
        view.update(result_fields(await handle.result()))
    elif desc.status == WorkflowExecutionStatus.RUNNING:
        state = None
        try:
            state = await handle.query(JobWorkflow.get_state, rpc_timeout=timedelta(seconds=2))
        except Exception:
            pass
        if state in TERMINAL_VALUES:
            # the workflow finished between describe and query: return the full result
            view.update(result_fields(await handle.result()))
        elif state:
            view["status"] = state
            try:
                approval_id = await handle.query(
                    JobWorkflow.get_approval, rpc_timeout=timedelta(seconds=2))
                if approval_id:
                    view["approval_id"] = approval_id
            except Exception:
                pass
    return view

async def _job_exists(client: Client, job_id: str) -> bool:
    try:
        await client.get_workflow_handle(job_id).describe()
        return True
    except RPCError as e:
        if e.status == RPCStatusCode.NOT_FOUND:
            return False
        raise

@app.post("/jobs", status_code=201)
async def create_job(body: JobCreate, request: Request, response: Response):
    client: Client = request.app.state.temporal
    mode = body.params.get("mode", "sim")
    if mode not in ("sim", "real"):
        raise HTTPException(422, "params.mode must be 'sim' or 'real'")
    approval_mode = body.params.get("approval_mode", "never")
    if approval_mode not in APPROVAL_MODES:
        raise HTTPException(422, f"params.approval_mode must be one of {list(APPROVAL_MODES)}")
    hold_in_queue = body.params.get("hold_in_queue", False)
    if not isinstance(hold_in_queue, bool):
        raise HTTPException(422, "params.hold_in_queue must be a boolean")
    scheduled = body.params.get("scheduled", False)
    if not isinstance(scheduled, bool):
        raise HTTPException(422, "params.scheduled must be a boolean")
    sim = body.params.get("sim", {})
    try:
        SimParams(**sim)
    except (ValidationError, TypeError) as e:
        raise HTTPException(422, f"invalid params.sim:{e}")

    job_id = make_job_id(body.tenant_id, body.idempotency_key)
    log = get_logger(job_id=job_id, tenant_id=body.tenant_id)
    if scheduled:
        try:
            await admit_or_reject(client, body.tenant_id, getattr(request.app.state, "gate", None))
        except HTTPException as rejection:
            if rejection.status_code == 429 and await _job_exists(client, job_id):
                metrics.JOBS_DUPLICATE_CREATES.inc()
                response.status_code = 200
                return {**await job_view(client, job_id), "created": False}
            raise
    now = datetime.now(timezone.utc)
    deadline_at = (now + timedelta(seconds=body.deadline_seconds)).isoformat()
    memo = {
        "tenant_id": body.tenant_id,
        "idempotency_key": body.idempotency_key,
        "priority": body.priority,
        "created_at": now.isoformat(),
        "deadline_at": deadline_at,
        "approval_mode": approval_mode,
        "scheduled": scheduled,
    }
    job_input = JobInput(
        job_id=job_id, tenant_id=body.tenant_id, mode=mode, sim=sim,
        limits=body.limits.model_dump(), priority=body.priority, deadline_at=deadline_at,
        approval_mode=approval_mode, hold_in_queue=hold_in_queue,scheduled=scheduled,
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
        response.status_code = 200
        return {**await job_view(client, job_id), "created": False}
    metrics.JOBS_CREATED.labels(body.tenant_id).inc()
    log.info("job_created", mode=mode, priority=body.priority, deadline_at=deadline_at,
             approval_mode=approval_mode)
    return {**await job_view(client, job_id), "created": True}


@app.get("/jobs/{job_id}")
async def get_job(job_id: str, request: Request):
    return await job_view(request.app.state.temporal, job_id)


async def _final_state(handle, desc) -> str:
    if desc.status == WorkflowExecutionStatus.COMPLETED:
        return (await handle.result()).state
    return STATUS_MAP.get(desc.status, "FAILED")


async def _deliver(client: Client, job_id: str, event_id: str, event_type: str,
                   payload: dict) -> tuple[int, dict]:
    """Send an event to the workflow as an Update and map the result to an HTTP status."""
    handle = client.get_workflow_handle(job_id, result_type=JobResult)
    log = get_logger(job_id=job_id, event_id=event_id)
    ev = EventIn(event_id=event_id, type=event_type, payload=payload,
                 received_at=datetime.now(timezone.utc).isoformat())
    started = time.perf_counter()
    unavailable = HTTPException(
        503, "worker unavailable, the event may not have been processed; "
             "retry with the same event_id", headers={"Retry-After": "5"})
    try:
        ack = await handle.execute_update(
            JobWorkflow.submit_event, ev, rpc_timeout=timedelta(seconds=EVENT_RPC_TIMEOUT_S))
    except WorkflowUpdateFailedError as e:
        metrics.EVENTS_INVALID.inc()
        raise HTTPException(422, f"event rejected: {e.cause}")
    except (WorkflowUpdateRPCTimeoutOrCancelledError, asyncio.TimeoutError):
        log.warning("event_delivery_timeout", event_type=event_type)
        raise unavailable
    except RPCError as e:
        try:
            desc = await handle.describe()
        except RPCError as e2:
            if e2.status == RPCStatusCode.NOT_FOUND:
                raise HTTPException(404, "job not found")
            raise HTTPException(502, f"temporal error: {e2.message}")
        if desc.status == WorkflowExecutionStatus.RUNNING:
            if e.status == RPCStatusCode.DEADLINE_EXCEEDED:
                raise unavailable
            raise HTTPException(502, f"temporal error: {e.message}")
        state = await _final_state(handle, desc)
        metrics.EVENTS.labels(event_type, "late").inc()
        log.info("event_late", event_type=event_type, state=state)
        return 409, {"event_id": event_id, "outcome": "late", "state": state,
                     "detail": f"job is already {state}", "original_outcome": ""}
    metrics.EVENTS.labels(event_type, ack.outcome).inc()
    metrics.EVENT_ACK_SECONDS.observe(time.perf_counter() - started)
    log.info("event_delivered", event_type=event_type, outcome=ack.outcome)
    return 200, asdict(ack)


@app.post("/jobs/{job_id}/events")
async def post_event(job_id: str, event: Event, request: Request, response: Response):
    if event.job_id != job_id:
        metrics.EVENTS_INVALID.inc()
        raise HTTPException(422, "job_id in the body does not match the URL")
    status, body = await _deliver(request.app.state.temporal, job_id, event.event_id,
                                  event.type.value, event.payload)
    response.status_code = status
    return body


class CancelBody(BaseModel):
    reason: str = ""


@app.post("/jobs/{job_id}/cancel")
async def cancel_job(job_id: str, request: Request, response: Response,
                     body: CancelBody | None = None):
    reason = body.reason if body else ""
    status, result = await _deliver(request.app.state.temporal, job_id,
                                    f"cancel:{job_id}", "cancel", {"reason": reason})
    response.status_code = status
    return result


@app.get("/metrics")
def metrics_endpoint():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)