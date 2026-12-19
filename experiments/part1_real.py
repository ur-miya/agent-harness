import asyncio
import sys
import uuid

import httpx
import pandas as pd
from temporalio.client import Client

from experiments.lib import (RESULTS, ROOT, ManagedProcess, assert_port_free, collect,
                             make_publisher, start_job, wait_result)
from harness import metrics_store
from harness.config import TEMPORAL_ADDRESS

REQUIRED = ["VLLM_BASE_URL", "VLLM_API_KEY", "VLLM_MODEL"]
OPTIONAL = ["LLM_THINKING", "LLM_TIMEOUT_S"]
RUNS = 3

def load_env(path) -> dict:
    env = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        env[k.strip()] = v.strip().strip('"').strip("'")
    return env

def preflight(env: dict) -> None:
    missing = [k for k in REQUIRED if not env.get(k)]
    if missing:
        raise SystemExit(f"missing or empty in .env: {missing}")
    r = httpx.get(env["VLLM_BASE_URL"].rstrip("/") + "/models",
                  headers={"Authorization": f"Bearer {env['VLLM_API_KEY']}"}, timeout=10)
    r.raise_for_status()
    ids = [m["id"] for m in r.json()["data"]]
    if env["VLLM_MODEL"] not in ids:
        raise SystemExit(f"model {env['VLLM_MODEL']} is not served; available: {ids}")
    print("vLLM reachable; models:", ids)

def step_details(job_id: str) -> dict:
    rows = metrics_store.fetch_attempts(job_id)
    out = {}
    for r in rows:
        if r["kind"] != "llm" or r["outcome"] != "success":
            continue
        s = r["step"]
        out[f"{s}_s"] = round(float(r.get("duration_s") or r.get("duration") or 0), 2)
        out[f"{s}_prompt_tok"] = r["prompt_tokens"]
        out[f"{s}_completion_tok"] = r["completion_tokens"]
        out[f"{s}_finish"] = r.get("finish_reason")
    out["any_simulated_llm"] = any(bool(r.get("simulated")) for r in rows if r["kind"] == "llm")
    return out

async def main() -> None:
    for port in (8001, 9100):
        assert_port_free(port)
    env = load_env(ROOT / ".env")
    preflight(env)
    metrics_store.ensure_schema()
    pub = make_publisher()
    worker = ManagedProcess("worker", [sys.executable, "-m", "harness.worker"],
                            "worker_started", {k: env[k] for k in REQUIRED + OPTIONAL if k in env})
    rows = []
    try:
        pub.start()
        worker.start()
        client = await Client.connect(TEMPORAL_ADDRESS)
        for i in range(1, RUNS + 1):
            job_id = f"exp-real-{uuid.uuid4().hex[:8]}"
            await start_job(client, job_id, sim={}, mode="real")
            await wait_result(client, job_id, timeout=600)
            m = await collect(client, job_id)
            m.update(step_details(job_id), scenario="real_llm", mode="real", run=i)
            rows.append(m)
            print(f"run {i}: {m['state']} {m['duration_s']}s tokens={m['tokens_reported']}", flush=True)
    finally:
        worker.kill()
        pub.kill()
    df = pd.DataFrame(rows)
    RESULTS.mkdir(parents=True, exist_ok=True)
    df.to_csv(RESULTS / "part1_real.csv", index=False)
    cols = ["run", "state", "reason", "duration_s", "attempts_total", "tokens_reported",
            "extract_info_s", "extract_info_prompt_tok", "extract_info_completion_tok",
            "generate_draft_s", "generate_draft_prompt_tok", "generate_draft_completion_tok",
            "any_simulated_llm", "extract_info_finish","generate_draft_finish"]
    print(df[[c for c in cols if c in df.columns]].to_string(index=False))

if __name__ == "__main__":
    asyncio.run(main())