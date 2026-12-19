"""Shared helpers for the Part 2 experiments. All operations go through the HTTP API."""
import asyncio
import sys
import time
import uuid
from collections import Counter
from contextlib import asynccontextmanager
from dataclasses import dataclass, field

import httpx
import numpy as np
import pandas as pd
from temporalio.api.enums.v1 import EventType
from temporalio.client import Client

from experiments.lib import (RESULTS, ManagedProcess, assert_port_free, make_publisher,
                             make_worker)
from harness import metrics_store
from harness.config import TEMPORAL_ADDRESS

API_URL = "http://127.0.0.1:8000"
TERMINAL_EVENT_TYPES = {
    "EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED", "EVENT_TYPE_WORKFLOW_EXECUTION_FAILED",
    "EVENT_TYPE_WORKFLOW_EXECUTION_TIMED_OUT", "EVENT_TYPE_WORKFLOW_EXECUTION_CANCELED",
    "EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED",
}


def make_api(extra_env: dict | None = None) -> ManagedProcess:
    return ManagedProcess(
        "api", [sys.executable, "-m", "uvicorn", "harness.api.app:app", "--port", "8000"],
        "Application startup complete", extra_env)


@dataclass
class Reply:
    status: int
    body: dict
    t_sent: float
    t_recv: float

    @property
    def outcome(self) -> str | None:
        return self.body.get("outcome")

    @property
    def rtt_s(self) -> float:
        return self.t_recv - self.t_sent


class Api:
    def __init__(self) -> None:
        self.http = httpx.AsyncClient(base_url=API_URL, timeout=60)

    async def close(self) -> None:
        await self.http.aclose()

    async def create(self, tenant: str, key: str, deadline_s: int = 600,
                     params: dict | None = None, limits: dict | None = None) -> str:
        body = {"tenant_id": tenant, "idempotency_key": key,
                "deadline_seconds": deadline_s, "params": params or {}}
        if limits:
            body["limits"] = limits
        r = await self.http.post("/jobs", json=body)
        r.raise_for_status()
        return r.json()["job_id"]

    async def get(self, job_id: str) -> dict:
        r = await self.http.get(f"/jobs/{job_id}")
        r.raise_for_status()
        return r.json()

    async def _post(self, path: str, body: dict | None = None) -> Reply:
        t_sent = time.time()
        r = await self.http.post(path, json=body)
        t_recv = time.time()
        try:
            payload = r.json()
        except ValueError:
            payload = {"raw": r.text}
        return Reply(r.status_code, payload, t_sent, t_recv)

    async def event(self, job_id: str, event_id: str, etype: str, payload: dict) -> Reply:
        return await self._post(f"/jobs/{job_id}/events", {
            "event_id": event_id, "job_id": job_id, "type": etype, "payload": payload})

    async def approve(self, job_id: str, event_id: str, approval_id: str,
                      decision: str = "approve", comment: str = "") -> Reply:
        return await self.event(job_id, event_id, "approval_decision", {
            "approval_id": approval_id, "decision": decision, "comment": comment})

    async def cancel(self, job_id: str, reason: str = "experiment") -> Reply:
        return await self._post(f"/jobs/{job_id}/cancel", {"reason": reason})


async def wait_for_view(api: Api, job_id: str, check, timeout: float = 60.0,
                        poll: float = 0.1) -> dict:
    end = time.monotonic() + timeout
    view: dict = {}
    while time.monotonic() < end:
        view = await api.get(job_id)
        if check(view):
            return view
        await asyncio.sleep(poll)
    raise TimeoutError(f"{job_id}: condition not met, last view: {view}")


def is_waiting(view: dict) -> bool:
    return view.get("status") == "WAITING_EVENT" and bool(view.get("approval_id"))


def is_status(*names: str):
    return lambda view: view.get("status") in names


async def history_stats(client: Client, job_id: str) -> dict:
    """Independent evidence from the Temporal event history of the workflow."""
    history = await client.get_workflow_handle(job_id).fetch_history()
    names: Counter = Counter()
    scheduled: Counter = Counter()
    for ev in history.events:
        name = EventType.Name(ev.event_type)
        names[name] += 1
        if name == "EVENT_TYPE_ACTIVITY_TASK_SCHEDULED":
            scheduled[ev.activity_task_scheduled_event_attributes.activity_type.name] += 1
    return {
        "workflow_task_failed": names["EVENT_TYPE_WORKFLOW_TASK_FAILED"],
        "terminal_events": sum(names[n] for n in TERMINAL_EVENT_TYPES),
        "updates_accepted": names["EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED"],
        "updates_completed": names["EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_COMPLETED"],
        "activity_scheduled": dict(scheduled),
        "event_type_counts": dict(names),
    }


def latency_summary(values: list[float]) -> dict:
    if not values:
        return {"n": 0, "p50": None, "p95": None, "max": None}
    arr = np.asarray(values, dtype=float)
    return {"n": len(arr), "p50": round(float(np.percentile(arr, 50)), 4),
            "p95": round(float(np.percentile(arr, 95)), 4), "max": round(float(arr.max()), 4)}


def pm(series) -> str:
    s = pd.to_numeric(series, errors="coerce").dropna()
    if s.empty:
        return "-"
    sd = s.std(ddof=1) if len(s) > 1 else 0.0
    return f"{s.mean():.2f} ± {sd:.2f}"


def to_markdown(df: pd.DataFrame) -> str:
    head = "| " + " | ".join(df.columns) + " |"
    sep = "|" + "|".join("---" for _ in df.columns) + "|"
    body = ["| " + " | ".join(str(v) for v in r) + " |" for r in df.itertuples(index=False)]
    return "\n".join([head, sep, *body])


def save_rows(name: str, rows: list[dict]) -> pd.DataFrame:
    RESULTS.mkdir(parents=True, exist_ok=True)
    df = pd.DataFrame(rows)
    df.to_csv(RESULTS / f"{name}.csv", index=False)
    return df


def save_markdown(name: str, text: str) -> None:
    RESULTS.mkdir(parents=True, exist_ok=True)
    (RESULTS / f"{name}.md").write_text(text, encoding="utf-8")


@dataclass
class Stack:
    pub: ManagedProcess
    api_proc: ManagedProcess
    client: Client
    api: Api
    workers: list = field(default_factory=list)
    worker_env: dict | None = None

    def _new_worker(self):
        if self.worker_env is None:
            return make_worker()
        return ManagedProcess("worker", [sys.executable, "-m", "harness.worker"],
                              "worker_started", self.worker_env)

    async def start_worker(self) -> tuple[ManagedProcess, float]:
        worker = self._new_worker()
        self.workers.append(worker)
        t_ready = await asyncio.to_thread(worker.start)
        return worker, t_ready


@asynccontextmanager
async def stack(start_worker: bool = True, api_env: dict | None = None, worker_env: dict | None = None):
    """Publisher + API (+ one worker) managed as child processes; killed on exit."""
    for port in (8000, 8001, 9100):
        assert_port_free(port)
    metrics_store.ensure_schema()
    pub, api_proc = make_publisher(), make_api(api_env)
    api = Api()
    s: Stack | None = None
    try:
        await asyncio.to_thread(pub.start)
        await asyncio.to_thread(api_proc.start)
        client = await Client.connect(TEMPORAL_ADDRESS)
        s = Stack(pub, api_proc, client, api, worker_env=worker_env)
        if start_worker:
            await s.start_worker()
        yield s
    finally:
        await api.close()
        for worker in (s.workers if s else []):
            worker.kill()
        api_proc.kill()
        pub.kill()


def unique_key(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:10]}"