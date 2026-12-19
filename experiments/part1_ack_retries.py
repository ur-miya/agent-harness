import asyncio
import uuid

import pandas as pd
from temporalio.client import Client

from experiments.lib import (RESULTS, assert_port_free, collect, make_publisher, make_worker,
                             start_job, wait_result)
from harness import metrics_store
from harness.config import TEMPORAL_ADDRESS
from harness.workflows.job import JobResult

BASE = {"latency_s": 0.2}
SCENARIOS = [
    ("lost_ack_1", {**BASE, "lost_ack_first_attempts": 1}),
    ("lost_ack_2", {**BASE, "lost_ack_first_attempts": 2}),
    ("lost_ack_4", {**BASE, "lost_ack_first_attempts": 4}),
    ("lost_ack_5", {**BASE, "lost_ack_first_attempts": 5}),
    ("transient_recovers", {**BASE, "fail_first_attempts": 3}),
    ("retries_exhausted", {**BASE, "fail_first_attempts": 4}),
    ("permanent_error", {**BASE, "permanent_error_steps": ["extract_info"]}),
    ("publish_outage", {**BASE, "publish_fail_first_attempts": 5}),
    ("reconcile_unavailable", {**BASE, "lost_ack_first_attempts": 5, "reconcile_fail_first_attempts": 3}),
]

def retry_gaps(job_id: str):
    rows = sorted(metrics_store.fetch_attempts(job_id), key=lambda r: r["started_at"])
    by_step: dict[str, list] = {}
    for r in rows:
        by_step.setdefault(r["step"], []).append(r["started_at"])
    step = max(by_step, key=lambda s: len(by_step[s]))
    ts = by_step[step]
    return step, [round((b - a).total_seconds(), 2) for a, b in zip(ts, ts[1:])]

async def run_one(client: Client, name: str, sim: dict) -> dict:
    job_id = f"exp-{name}-{uuid.uuid4().hex[:8]}"
    await start_job(client, job_id, sim)
    res = await wait_result(client, job_id)
    desc = await client.get_workflow_handle(job_id).describe()
    m = await collect(client, job_id)
    step, gaps = retry_gaps(job_id)
    m.update(scenario=name, temporal_status=desc.status.name, gap_step=step,
             attempt_gaps_s=str(gaps), detail=str(getattr(res, "detail", ""))[:160])
    return m

async def main():
    for port in (8001, 9100):
        assert_port_free(port)
    metrics_store.ensure_schema()
    pub, worker = make_publisher(), make_worker()
    rows = []
    try:
        pub.start()
        worker.start()
        client = await Client.connect(TEMPORAL_ADDRESS)
        for name, sim in SCENARIOS:
            rows.append(await run_one(client, name, sim))
    finally:
        worker.kill()
        pub.kill()
    df = pd.DataFrame(rows)
    RESULTS.mkdir(parents=True, exist_ok=True)
    df.to_csv(RESULTS / "part1_ack_retries_single.csv", index=False)
    cols = ["scenario", "state", "reason", "temporal_status", "duration_s", "attempts_total",
            "repeated_publish_calls", "publisher_requests", "logical_publications",
            "duplicate_logical_publications", "gap_step", "attempt_gaps_s", "reconciled"]
    print(df[cols].to_string(index=False))
    print(df[["scenario", "detail"]].to_string(index=False))

if __name__ == "__main__":
    asyncio.run(main())