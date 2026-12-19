import asyncio
import sys
import uuid

import pandas as pd
from temporalio.client import Client

from experiments.lib import (RESULTS, ROOT, ManagedProcess, assert_port_free, collect,
                             make_publisher, start_job, wait_for, wait_result)
from experiments.part1_kill import in_flight
from experiments.part1_real import OPTIONAL, REQUIRED, load_env, preflight, step_details
from experiments.part1_series import pm, to_markdown
from harness import metrics_store
from harness.config import TEMPORAL_ADDRESS

HEARTBEAT_TIMEOUT_S = 15
RUNS = 3

def make_worker_with_env(env: dict) -> ManagedProcess:
    extra = {k: env[k] for k in REQUIRED + OPTIONAL if k in env}
    return ManagedProcess("worker", [sys.executable, "-m", "harness.worker"],
                          "worker_started", extra)

async def run_real(client: Client, scenario: str, env: dict, kill: bool,
                   settle_s: float = 1.0, downtime_s: float = 0.0) -> dict:
    job_id = f"exp-{scenario}-{uuid.uuid4().hex[:8]}"
    w1, w2 = make_worker_with_env(env), make_worker_with_env(env)
    t_ready = None
    try:
        await asyncio.to_thread(w1.start)
        await start_job(client, job_id, sim={}, mode="real")
        if kill:
            await asyncio.to_thread(wait_for, job_id, in_flight("generate_draft"))
            await asyncio.sleep(settle_s)
            w1.kill()
            await asyncio.sleep(downtime_s)
            t_ready = await asyncio.to_thread(w2.start)
        await wait_result(client, job_id, timeout=600)
        m = await collect(client, job_id, t_ready)
    finally:
        w1.kill()
        w2.kill()
    m.update(step_details(job_id), scenario=scenario, downtime_s=downtime_s, mode="real")
    return m

def summarize(df: pd.DataFrame) -> pd.DataFrame:
    rows = []
    for sc, d in df.groupby("scenario", sort=False):
        rows.append({
            "scenario": sc, "n": len(d),
            "state": ", ".join(f"{k} x{v}" for k, v in d["state"].value_counts().items()),
            "duration_s": pm(d["duration_s"]), "recovery_s": pm(d["recovery_s"]),
            "attempts": pm(d["attempts_total"]),
            "interrupted": pm(d["interrupted_attempts"]),
            "repeated_llm": pm(d["repeated_llm_calls"]),
            "duplicates_max": int(d["duplicate_logical_publications"].max()),
            "extra_tokens_est": pm(d["extra_tokens_est"]),
            "tokens_reported": pm(d["tokens_reported"]),
        })
    return pd.DataFrame(rows)

async def main() -> None:
    for port in (8001, 9100):
        assert_port_free(port)
    env = load_env(ROOT / ".env")
    preflight(env)
    metrics_store.ensure_schema()
    pub = make_publisher()
    rows: list[dict] = []
    try:
        pub.start()
        client = await Client.connect(TEMPORAL_ADDRESS)
        for i in range(1, RUNS + 1):
            rows.append(await run_real(client, "real_control", env, kill=False))
            rows.append(await run_real(client, "real_kill_short_downtime", env,
                                       kill=True, downtime_s=2.0))
            rows.append(await run_real(client, "real_kill_long_downtime", env,
                                       kill=True, downtime_s=HEARTBEAT_TIMEOUT_S + 5.0))
            print(f"round {i} done", flush=True)
    finally:
        pub.kill()
    df = pd.DataFrame(rows)
    df["recovery_s"] = pd.to_numeric(df["recovery_s"], errors="coerce")
    RESULTS.mkdir(parents=True, exist_ok=True)
    df.to_csv(RESULTS / "part1_real_kill_runs.csv", index=False)
    summary = summarize(df)
    summary.to_csv(RESULTS / "part1_real_kill_summary.csv", index=False)
    (RESULTS / "part1_real_kill_summary.md").write_text(to_markdown(summary), encoding="utf-8")
    print(to_markdown(summary))

if __name__ == "__main__":
    asyncio.run(main())