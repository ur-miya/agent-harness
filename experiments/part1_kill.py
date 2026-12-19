import asyncio
import uuid

import pandas as pd
from temporalio.client import Client

from experiments.lib import (RESULTS, assert_port_free, collect, make_publisher, make_worker,
                             start_job, wait_for, wait_result)
from harness import metrics_store
from harness.config import TEMPORAL_ADDRESS

HEARTBEAT_TIMEOUT_S = 15  

def succeeded(step):
    return lambda rows: any(r["step"] == step and r["outcome"] == "success" for r in rows)

def in_flight(step):
    return lambda rows: any(r["step"] == step and r["outcome"] is None for r in rows)

async def run_control(client, scenario, sim):
    job_id = f"exp-{scenario}-{uuid.uuid4().hex[:8]}"
    worker = make_worker()
    try:
        t_ready = await asyncio.to_thread(worker.start)
        await start_job(client, job_id, sim)
        await wait_result(client, job_id)
        m = await collect(client, job_id)
    finally:
        worker.kill()
    m.update(scenario=scenario, downtime_s=0.0)
    return m

async def run_kill(client, scenario, sim, wait_pred, settle_s, downtime_s):
    job_id = f"exp-{scenario}-{uuid.uuid4().hex[:8]}"
    worker = make_worker()
    worker2 = make_worker()
    try:
        await asyncio.to_thread(worker.start)
        await start_job(client, job_id, sim)
        await asyncio.to_thread(wait_for, job_id, wait_pred)
        await asyncio.sleep(settle_s)
        worker.kill()
        await asyncio.sleep(downtime_s)
        t_ready = await asyncio.to_thread(worker2.start)
        await wait_result(client, job_id)
        m = await collect(client, job_id, t_ready)
    finally:
        worker.kill()
        worker2.kill()
    m.update(scenario=scenario, downtime_s=downtime_s)
    return m

async def main():
    for port in (8001, 9100):
        assert_port_free(port)
    metrics_store.ensure_schema()
    pub = make_publisher()
    rows = []
    try:
        pub.start()
        client = await Client.connect(TEMPORAL_ADDRESS)
        gap = {"latency_s": 1.0, "inter_step_delay_s": 6.0}
        llm = {"latency_s": 4.0}
        rows.append(await run_control(client, "gap_control", gap))
        rows.append(await run_kill(client, "kill_between_steps", gap,
                                   succeeded("extract_info"), 1.0, 8.0))
        rows.append(await run_control(client, "llm_control", llm))
        rows.append(await run_kill(client, "kill_llm_short_downtime", llm,
                                   in_flight("generate_draft"), 1.5, 2.0))
        rows.append(await run_kill(client, "kill_llm_long_downtime", llm,
                                   in_flight("generate_draft"), 1.5, HEARTBEAT_TIMEOUT_S + 5.0))
    finally:
        pub.kill()
    df = pd.DataFrame(rows)
    RESULTS.mkdir(parents=True, exist_ok=True)
    df.to_csv(RESULTS / "part1_kill_single.csv", index=False)
    cols = ["scenario", "state", "duration_s", "attempts_total", "interrupted_attempts",
            "repeated_llm_calls", "repeated_tool_calls", "duplicate_logical_publications",
            "extra_tokens_est", "recovery_s", "downtime_s"]
    print(df[cols].to_string(index=False))

if __name__ == "__main__":
    asyncio.run(main())