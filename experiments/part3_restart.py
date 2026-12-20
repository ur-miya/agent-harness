import argparse
import asyncio
import json
import platform
import time
from datetime import timedelta

import pandas as pd

from experiments import lib
from experiments.lib2 import RESULTS, pm, save_markdown, save_rows, stack, to_markdown, unique_key
from experiments.part3_load import read_stats, wait_dispatcher_ready
from harness.config import TASK_QUEUE
from harness.scheduler.dispatcher import (DISPATCHER_ID, DispatcherConfig, DispatcherWorkflow,
                                          ensure_dispatcher)

TENANTS = ["t-a", "t-b", "t-c"]


async def submit_all(s, seed: int, n: int, latency_s: float, tag: str) -> list[str]:
    async def one(i: int) -> str:
        body = {"tenant_id": TENANTS[i % len(TENANTS)], "idempotency_key": unique_key(f"{tag}-s{seed}-{i}"),
                "deadline_seconds": 900,
                "params": {"scheduled": True, "approval_mode": "never",
                           "sim": {"seed": seed * 1000 + i, "latency_s": latency_s, "latency_jitter_s": 0.0}}}
        r = await s.api.http.post("/jobs", json=body)
        if r.status_code != 201:
            raise RuntimeError(f"create failed: {r.status_code} {r.text[:200]}")
        return r.json()["job_id"]

    return list(await asyncio.gather(*[one(i) for i in range(n)]))


async def collect_job(s, job_id: str, t_ready) -> dict:
    # lib.collect calls describe() before result(), so wait for the job to close first
    await asyncio.wait_for(s.client.get_workflow_handle(job_id).result(), 900)
    return await lib.collect(s.client, job_id, t_ready)


def total_cost(row: dict) -> float:
    return sum(row[f"cost:{t}"] for t in TENANTS)


async def run_one(s, arm: str, seed: int, args) -> dict:
    cfg = DispatcherConfig(policy="fair", max_active=args.max_active, max_active_per_tenant=None,
                           max_queued=200, max_queued_per_tenant=100, quantum_s=1.0, aging_s=30.0)
    await ensure_dispatcher(s.client, cfg, TASK_QUEUE, replace=True)
    await wait_dispatcher_ready(s.client, "fair")
    t0 = time.time()
    jobs = await submit_all(s, seed, args.jobs, args.latency, f"p3r-{arm}")
    samples: list[dict] = []
    pre = t_kill = t_ready = None
    need_queued = min(args.min_queued, max(1, args.jobs - 2 * args.max_active))
    if arm == "kill":
        end = time.monotonic() + 60
        while True:
            st = await read_stats(s.client, TENANTS, t0)
            samples.append(st)
            if st["active"] >= args.max_active and st["queued"] >= need_queued:
                break
            if time.monotonic() > end:
                raise TimeoutError("the queue never filled up")
            await asyncio.sleep(0.3)
        await asyncio.sleep(1.0)
        pre = await read_stats(s.client, TENANTS, t0)
        t_kill = await asyncio.to_thread(s.workers[-1].kill)
        await asyncio.sleep(args.down_s)
        _, t_ready = await s.start_worker()
    done = asyncio.gather(*[collect_job(s, j, t_ready) for j in jobs])
    while not done.done():
        try:
            samples.append(await read_stats(s.client, TENANTS, t0))
        except Exception:
            pass
        await asyncio.wait({done}, timeout=0.5)
    results = done.result()
    makespan = time.time() - t0
    await asyncio.sleep(1.0)
    final = await s.client.get_workflow_handle(DISPATCHER_ID).query(
        DispatcherWorkflow.get_stats, rpc_timeout=timedelta(seconds=5))

    grant_after_ready = first_attempt = None
    if arm == "kill":
        post = [x for x in samples if t0 + x["t"] >= t_ready]
        first = next((x for x in post if total_cost(x) > total_cost(pre) + 1e-6), None)
        grant_after_ready = round(t0 + first["t"] - t_ready, 2) if first else None
        rec = [r["recovery_s"] for r in results if r.get("recovery_s") is not None]
        first_attempt = round(min(rec), 2) if rec else None
    allrows = samples + ([pre] if pre else [])
    return {
        "arm": arm, "seed": seed, "jobs": len(jobs),
        "succeeded": sum(1 for r in results if r.get("state") == "SUCCEEDED"),
        "not_succeeded": [r.get("state") for r in results if r.get("state") != "SUCCEEDED"],
        "logical_publications": sum(r.get("logical_publications", 0) for r in results),
        "duplicate_publications": sum(r.get("duplicate_logical_publications", 0) for r in results),
        "interrupted_attempts": sum(r.get("interrupted_attempts", 0) for r in results),
        "repeated_llm_calls": sum(r.get("repeated_llm_calls", 0) for r in results),
        "repeated_tool_calls": sum(r.get("repeated_tool_calls", 0) for r in results),
        "repeated_publish_calls": sum(r.get("repeated_publish_calls", 0) for r in results),
        "makespan_s": round(makespan, 1),
        "pre_kill_queued": pre["queued"] if pre else None,
        "pre_kill_active": pre["active"] if pre else None,
        "down_s": args.down_s if arm == "kill" else None,
        "first_attempt_after_ready_s": first_attempt, "first_grant_after_ready_s": grant_after_ready,
        "limit_violations": sum(1 for x in allrows if x["active"] > args.max_active),
        "max_active_seen": max(x["active"] for x in allrows) if allrows else None,
        "leases_expired": final.get("leases_expired"), "dispatcher_generation": final.get("generation"),
        "final_active": final["active"], "final_queued": final["queued"],
    }


def summarize(rows: list[dict], args) -> str:
    df = pd.DataFrame(rows)
    out = {}
    for arm, g in df.groupby("arm"):
        out[arm] = {
            "runs": len(g),
            "jobs per run": args.jobs,
            "jobs succeeded (total)": f"{int(g.succeeded.sum())} of {int(g.jobs.sum())}",
            "logical publications (total)": int(g.logical_publications.sum()),
            "duplicate logical publications": int(g.duplicate_publications.sum()),
            "interrupted attempts per run": pm(g.interrupted_attempts),
            "repeated LLM calls per run": pm(g.repeated_llm_calls),
            "repeated tool calls per run": pm(g.repeated_tool_calls),
            "repeated publish calls per run": pm(g.repeated_publish_calls),
            "time to finish all jobs, s": pm(g.makespan_s),
            "queued / active at the kill": (f"{pm(g.pre_kill_queued)} / {pm(g.pre_kill_active)}"
                                            if arm == "kill" else "-"),
            "first resumed attempt after worker ready, s": (pm(g.first_attempt_after_ready_s)
                                                            if arm == "kill" else "-"),
            "first new slot grant after worker ready, s": (pm(g.first_grant_after_ready_s)
                                                           if arm == "kill" else "-"),
            "samples above the slot limit": int(g.limit_violations.sum()),
            "max active steps seen": int(g.max_active_seen.max()),
            "lease expirations": int(g.leases_expired.fillna(0).sum()),
            "active / queued at the end (max)": f"{int(g.final_active.max())} / {int(g.final_queued.max())}",
        }
    table = pd.DataFrame(out).reset_index().rename(columns={"index": "metric"})
    return (f"# Part 3 worker restart with a non-empty dispatcher queue\n\n"
            f"{args.jobs} scheduled jobs per run (3 tenants, steps of {args.latency} s), {args.max_active} slots, "
            f"worker down for {args.down_s} s in the kill arm, seeds {args.seeds}. Values are mean and sd over "
            f"runs.\n\n{to_markdown(table)}\n")


async def main(args) -> None:
    seeds = [int(x) for x in args.seeds.split(",")]
    rows = []
    async with stack() as s:
        for seed in seeds:
            for arm in ("control", "kill"):
                row = await run_one(s, arm, seed, args)
                rows.append(row)
                print(f"{arm} seed={seed}: {row['succeeded']}/{row['jobs']} succeeded, "
                      f"dup={row['duplicate_publications']}, makespan={row['makespan_s']} s, "
                      f"grant_after_ready={row['first_grant_after_ready_s']}, "
                      f"violations={row['limit_violations']}, end={row['final_active']}/{row['final_queued']}",
                      flush=True)
    save_rows(args.out + "_runs", rows)
    save_markdown(args.out + "_summary", summarize(rows, args))
    (RESULTS / f"{args.out}_meta.json").write_text(json.dumps({
        "args": vars(args), "python": platform.python_version(), "platform": platform.platform(),
        "started_at": time.strftime("%Y-%m-%d %H:%M:%S")}, indent=2), encoding="utf-8")


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--seeds", default="301,302,303")
    p.add_argument("--jobs", type=int, default=30)
    p.add_argument("--latency", type=float, default=1.5)
    p.add_argument("--max-active", type=int, default=4)
    p.add_argument("--min-queued", type=int, default=10)
    p.add_argument("--down-s", type=float, default=8.0)
    p.add_argument("--out", default="part3_restart")
    asyncio.run(main(p.parse_args()))