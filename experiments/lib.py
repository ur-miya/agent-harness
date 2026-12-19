import asyncio
import os
import socket
import subprocess
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

import psycopg
from temporalio.client import Client

from harness import metrics_store
from harness.config import TASK_QUEUE
from harness.publisher import app as publisher
from harness.workflows.job import JobInput, JobResult, JobWorkflow

ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT / "experiments" / "results"
LOG_DIR = RESULTS / "logs"

def assert_port_free(port: int) -> None:
    with socket.socket() as s:
        s.settimeout(0.3)
        if s.connect_ex(("127.0.0.1", port)) == 0:
            raise RuntimeError(
                f"port {port} is busy: stop the manually started worker/publisher first")

class ManagedProcess:
    def __init__(self, name: str, args: list[str], ready_marker: str, extra_env: dict | None = None):
        self.name, self.args, self.ready_marker = name, args, ready_marker
        self.extra_env = extra_env or {}
        self.proc: subprocess.Popen | None = None

    def start(self, timeout: float = 60.0) -> float:
        """Start the process; return the wall-clock time at which it reported readiness."""
        LOG_DIR.mkdir(parents=True, exist_ok=True)
        self._log = open(LOG_DIR / f"{self.name}-{int(time.time())}.log", "w", encoding="utf-8")
        env = {**os.environ, "PYTHONPATH": str(ROOT / "src"),
               "PYTHONUNBUFFERED": "1", **self.extra_env}
        self.proc = subprocess.Popen(
            self.args, cwd=ROOT, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            text=True, encoding="utf-8", bufsize=1)
        self._ready = threading.Event()
        threading.Thread(target=self._pump, daemon=True).start()
        if not self._ready.wait(timeout):
            self.kill()
            raise RuntimeError(f"{self.name} did not become ready within {timeout}s; see {self._log.name}")
        return time.time()

    def _pump(self) -> None:
        for line in self.proc.stdout:
            self._log.write(line)
            self._log.flush()
            if self.ready_marker in line:
                self._ready.set()

    def kill(self) -> float:
        """Hard kill of the whole process tree (no cleanup handlers run)."""
        t = time.time()
        if self.proc and self.proc.poll() is None:
            if os.name == "nt":  # the venv python.exe is a launcher: kill the tree
                subprocess.run(["taskkill", "/F", "/T", "/PID", str(self.proc.pid)],
                               capture_output=True)
            else:
                self.proc.kill()
            self.proc.wait()
        return t

def make_publisher() -> ManagedProcess:
    return ManagedProcess(
        "publisher",
        [sys.executable, "-m", "uvicorn", "harness.publisher.app:app", "--port", "8001"],
        "Application startup complete", {"PUBLISHER_ALLOW_CHAOS": "1"})

def make_worker() -> ManagedProcess:
    return ManagedProcess("worker", [sys.executable, "-m", "harness.worker"], "worker_started")

async def start_job(client: Client, job_id: str, sim: dict, limits: dict | None = None,
                    mode: str = "sim") -> None:
    inp = JobInput(job_id=job_id, tenant_id="t1", mode=mode, sim=sim, limits=limits or {})
    await client.start_workflow(JobWorkflow.run, inp, id=job_id, task_queue=TASK_QUEUE)

async def wait_result(client: Client, job_id: str, timeout: float = 180.0) -> JobResult:
    handle = client.get_workflow_handle(job_id, result_type=JobResult)
    return await asyncio.wait_for(handle.result(), timeout)

def wait_for(job_id: str, predicate, timeout: float = 60.0, poll: float = 0.05) -> list[dict]:
    """Block until predicate(rows of activity_attempts for the job) is true."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        rows = metrics_store.fetch_attempts(job_id)
        if predicate(rows):
            return rows
        time.sleep(poll)
    raise TimeoutError(f"condition not met for {job_id}")

def publisher_counts(job_id: str) -> tuple[int, int]:
    with psycopg.connect(publisher.dsn()) as conn:
        pubs = conn.execute(
            "SELECT count(*) FROM publications WHERE job_id=%s", (job_id,)).fetchone()[0]
        reqs = conn.execute(
            "SELECT count(*) FROM publication_requests WHERE job_id=%s", (job_id,)).fetchone()[0]
    return pubs, reqs

async def collect(client: Client, job_id: str, t_worker_ready: float | None = None) -> dict:
    handle = client.get_workflow_handle(job_id, result_type=JobResult)
    desc = await handle.describe()
    res = await handle.result()
    rows = metrics_store.fetch_attempts(job_id)

    def stats(kind: str):
        rs = [r for r in rows if r["kind"] == kind]
        steps = {r["step"] for r in rs}
        return rs, len(rs) - len(steps)

    llm_rows, repeated_llm = stats("llm")
    tool_rows, repeated_tool = stats("tool")
    pub_rows, repeated_pub = stats("publish")

    extra_tokens = 0
    for step in {r["step"] for r in llm_rows}:
        attempts = [r for r in llm_rows if r["step"] == step]
        ok = [r for r in attempts if r["outcome"] == "success"]
        if ok:
            extra_tokens += (len(attempts) - 1) * (ok[0]["prompt_tokens"] + ok[0]["completion_tokens"])

    pubs, reqs = publisher_counts(job_id)
    recovery = None
    if t_worker_ready is not None:
        ready = datetime.fromtimestamp(t_worker_ready, timezone.utc)
        later = [r["started_at"] for r in rows if r["started_at"] > ready]
        if later:
            recovery = (min(later) - ready).total_seconds()

    return {
        "job_id": job_id, "state": res.state, "reason": res.reason,
        "duration_s": round((desc.close_time - desc.start_time).total_seconds(), 3),
        "attempts_total": len(rows),
        "interrupted_attempts": sum(1 for r in rows if r["outcome"] is None),
        "repeated_llm_calls": repeated_llm, "repeated_tool_calls": repeated_tool,
        "repeated_publish_calls": repeated_pub,
        "logical_publications": pubs, "publisher_requests": reqs,
        "duplicate_logical_publications": max(0, pubs - 1),
        "extra_tokens_est": extra_tokens, "tokens_reported": res.total_tokens,
        "recovery_s": None if recovery is None else round(recovery, 3),
        "reconciled": getattr(res, "reconciled", False),
    }