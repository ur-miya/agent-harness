import asyncio
import contextlib
import os
import time
from dataclasses import dataclass, field

import httpx
from temporalio import activity

from harness.errors import PermanentError, TransientError
from harness.llm_real import RealLLM
from harness.logging_setup import get_logger
from harness.sim.llm import SimLLM
from harness.sim.params import SimParams, check_faults
from harness.sim.tools import sim_fetch_documents
from harness import metrics, metrics_store

@dataclass
class StepInput:
    job_id: str
    tenant_id: str
    mode: str = "sim"                       # "sim" | "real"
    sim: dict = field(default_factory=dict)  # SimParams as a dict
    payload: dict = field(default_factory=dict)

def _llm(inp: StepInput):
    if inp.mode == "real":
        return RealLLM.from_env()
    return SimLLM(SimParams(**inp.sim))

def _http_client() -> httpx.AsyncClient:
    return httpx.AsyncClient(timeout=10)

KINDS = {"fetch_documents": "tool", "extract_info": "llm",
         "generate_draft": "llm", "publish_report": "publish", "reconcile_publication": "reconcile"}

async def _safe_db(log, fn, *args):
    try:
        await asyncio.to_thread(fn, *args)
    except Exception as e:  # measurement must never break the job
        log.error("attempt_log_failed", error=str(e))

async def _with_heartbeat(coro, interval: float = 5.0):
    async def beat():
        while True:
            activity.heartbeat()
            await asyncio.sleep(interval)
    task = asyncio.create_task(beat())
    try:
        return await coro
    finally:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task

async def _instrumented(step: str, inp: StepInput, fn):
    info = activity.info()
    attempt = info.attempt
    log = get_logger(job_id=inp.job_id, tenant_id=inp.tenant_id, step=step, attempt=attempt)
    key = (info.workflow_id, info.activity_id, attempt)
    log.info("step_started")
    await _safe_db(log, metrics_store.record_start, *key, inp.job_id, inp.tenant_id, step, KINDS[step])
    t0 = time.perf_counter()
    try:
        result = await _with_heartbeat(fn(attempt))
    except Exception as e:
        duration = time.perf_counter() - t0
        outcome = ("permanent_error" if isinstance(e, PermanentError)
                   else "transient_error" if isinstance(e, TransientError) else "other_error")
        log.warning("step_failed", error_type=type(e).__name__, error=str(e),
                    duration_s=round(duration, 3))
        await _safe_db(log, metrics_store.record_finish, *key, outcome,
                       type(e).__name__, duration, None, None, None)
        metrics.ACTIVITY_ATTEMPTS.labels(step, outcome).inc()
        metrics.ACTIVITY_DURATION.labels(step).observe(duration)
        raise
    duration = time.perf_counter() - t0
    pt = result.get("prompt_tokens") if isinstance(result, dict) else None
    ct = result.get("completion_tokens") if isinstance(result, dict) else None
    sim = result.get("simulated") if isinstance(result, dict) else None
    fr = result.get("finish_reason") if isinstance(result, dict) else None
    log.info("step_succeeded", duration_s=round(duration, 3), finish_reason=fr)
    await _safe_db(log, metrics_store.record_finish, *key, "success", None, duration,
                   pt, ct, sim, fr)
    metrics.ACTIVITY_ATTEMPTS.labels(step, "success").inc()
    metrics.ACTIVITY_DURATION.labels(step).observe(duration)
    if fr:
        metrics.LLM_FINISH.labels(step, fr).inc()
    if pt is not None:
        metrics.LLM_TOKENS.labels("prompt", str(bool(sim))).inc(pt)
        metrics.LLM_TOKENS.labels("completion", str(bool(sim))).inc(ct)
    return result

def _usage(res) -> dict:
    return {"prompt_tokens": res.prompt_tokens, "completion_tokens": res.completion_tokens,
            "latency_s": res.latency_s, "simulated": res.simulated,
            "finish_reason": res.finish_reason}

@activity.defn
async def fetch_documents(inp: StepInput) -> list[dict]:
    async def run(attempt):
        return await sim_fetch_documents(
            job_id=inp.job_id, attempt=attempt, params=SimParams(**inp.sim))
    return await _instrumented("fetch_documents", inp, run)

@activity.defn
async def extract_info(inp: StepInput) -> dict:
    docs = inp.payload["documents"]
    prompt = "Extract the key facts from these documents:\n" + "\n".join(
        f"- {d['title']}: {d['text']}" for d in docs)
    async def run(attempt):
        res = await _llm(inp).complete(job_id=inp.job_id, step="extract_info",
                                       attempt=attempt, prompt=prompt, max_tokens=1024)
        return {"facts": res.text, **_usage(res)}
    return await _instrumented("extract_info", inp, run)

@activity.defn
async def generate_draft(inp: StepInput) -> dict:
    prompt = "Write a short report based on these facts:\n" + inp.payload["facts"]
    if inp.payload.get("reviewer_comment"):
        prompt += "\nReviewer comment to address: " + inp.payload["reviewer_comment"]
    async def run(attempt):
        res = await _llm(inp).complete(job_id=inp.job_id, step="generate_draft",
                                       attempt=attempt, prompt=prompt, max_tokens=1024)
        return {"draft": res.text, **_usage(res)}
    return await _instrumented("generate_draft", inp, run)

@activity.defn
async def publish_report(inp: StepInput) -> dict:
    sim = SimParams(**inp.sim)
    key = f"{inp.job_id}:publish"          # stable across all attempts
    async def run(attempt):
        check_faults(sim, inp.job_id, "publish_report", attempt)   # failure before the request
        if attempt <= sim.publish_fail_first_attempts:
            raise TransientError("simulated publisher outage (request not sent)")
        headers = {}
        if attempt <= sim.lost_ack_first_attempts:
            headers["X-Simulate-Lost-Ack"] = "1"                   # effect commits, ack is lost
        url = os.getenv("PUBLISHER_URL", "http://localhost:8001")
        try:
            async with _http_client() as client:
                r = await client.post(f"{url}/publications", headers=headers, json={
                    "idempotency_key": key, "job_id": inp.job_id,
                    "tenant_id": inp.tenant_id, "report": inp.payload["report"]})
        except httpx.TransportError as e:
            raise TransientError(f"publisher unreachable: {e}") from e
        if r.status_code >= 500:
            raise TransientError(f"publisher returned {r.status_code}")
        if r.status_code >= 400:
            raise PermanentError(f"publisher rejected the request: {r.status_code} {r.text}")
        data = r.json()
        if data.get("duplicate"):
            metrics.PUBLISH_DUPLICATES.inc()
        return data
    return await _instrumented("publish_report", inp, run)

@activity.defn
async def reconcile_publication(inp: StepInput) -> dict:
    """Ask the publisher whether the publication exists after publish_report gave up."""
    sim = SimParams(**inp.sim)
    key = f"{inp.job_id}:publish"
    async def run(attempt):
        if attempt <= sim.reconcile_fail_first_attempts:
            raise TransientError("simulated reconciliation lookup failure")
        url = os.getenv("PUBLISHER_URL", "http://localhost:8001")
        try:
            async with _http_client() as client:
                r = await client.get(f"{url}/publications/by-key/{key}")
        except httpx.TransportError as e:
            raise TransientError(f"publisher unreachable: {e}") from e
        if r.status_code == 404:
            return {"found": False}
        if r.status_code >= 500:
            raise TransientError(f"publisher returned {r.status_code}")
        if r.status_code >= 400:
            raise PermanentError(f"publisher rejected the lookup: {r.status_code}")
        return {"found": True, "publication_id": r.json()["publication_id"]}
    return await _instrumented("reconcile_publication", inp, run)