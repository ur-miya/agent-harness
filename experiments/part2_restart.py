import argparse
import asyncio
import time
from datetime import datetime

import pandas as pd

from experiments.lib import publisher_counts
from experiments.lib2 import (history_stats, is_status, is_waiting, save_markdown, save_rows,
                              stack, to_markdown, unique_key, wait_for_view)

TENANT = "exp-restart"
SIM = {"seed": 42, "latency_s": 0.05}
ENV = {"EVENT_RPC_TIMEOUT_S": "90"}
TERMINAL = is_status("SUCCEEDED", "FAILED", "CANCELLED", "TIMED_OUT")
STEPS = ["fetch_documents", "extract_info", "generate_draft"]


async def make_jobs(s, n, deadline_s):
    params = {"approval_mode": "always", "sim": SIM}
    jobs = await asyncio.gather(*[
        s.api.create(TENANT, unique_key("rs"), deadline_s, params) for _ in range(n)])
    views = await asyncio.gather(*[wait_for_view(s.api, j, is_waiting) for j in jobs])
    return jobs, views


async def inspect(s, job):
    stats = await history_stats(s.client, job)
    pubs, _ = await asyncio.to_thread(publisher_counts, job)
    sched = stats["activity_scheduled"]
    once = all(sched.get(a, 0) == 1 for a in STEPS)
    return stats, pubs, once, sched.get("publish_report", 0)


async def resume_then_approve(n):
    scenario = "restart_then_approve"
    async with stack(api_env=ENV) as s:
        jobs, v0 = await make_jobs(s, n, 600)
        s.workers[-1].kill()
        await asyncio.sleep(2.0)
        await s.start_worker()
        t_ready = time.time()

        async def one(i):
            try:
                v1 = await wait_for_view(s.api, jobs[i], is_waiting, timeout=90)
                t_query = time.time() - t_ready
                ack = await s.api.approve(jobs[i], f"{jobs[i]}:a", v0[i]["approval_id"])
                final = await wait_for_view(s.api, jobs[i], TERMINAL, timeout=60)
                stats, pubs, once, publish_calls = await inspect(s, jobs[i])
                same = (v1["approval_id"] == v0[i]["approval_id"]
                        and v1["deadline_at"] == v0[i]["deadline_at"])
                ok = (same and ack.outcome == "applied" and final["status"] == "SUCCEEDED"
                      and once and pubs == 1 and publish_calls == 1
                      and stats["workflow_task_failed"] == 0 and stats["terminal_events"] == 1)
                return {"scenario": scenario, "run": i, "job_id": jobs[i],
                        "same_approval_and_deadline": same, "ack": ack.outcome,
                        "state": final["status"], "steps_once": once, "publications": pubs,
                        "resume_s": round(t_query, 3), "workflow_task_failed":
                        stats["workflow_task_failed"], "terminal_events": stats["terminal_events"],
                        "ok": bool(ok), "error": ""}
            except Exception as e:
                return {"scenario": scenario, "run": i, "ok": False,
                        "error": f"{type(e).__name__}: {e}"}

        return list(await asyncio.gather(*[one(i) for i in range(n)]))


async def deadline_passes_while_down(n):
    scenario = "deadline_passes_while_down"
    async with stack(api_env=ENV) as s:
        jobs, v0 = await make_jobs(s, n, 12)
        s.workers[-1].kill()
        deadline_ts = max(datetime.fromisoformat(v["deadline_at"]).timestamp() for v in v0)
        await asyncio.sleep(max(0.0, deadline_ts + 3.0 - time.time()))
        await s.start_worker()
        t_ready = time.time()

        async def one(i):
            try:
                final = await wait_for_view(s.api, jobs[i], TERMINAL, timeout=90)
                t_done = time.time() - t_ready
                late = await s.api.approve(jobs[i], f"{jobs[i]}:late", v0[i]["approval_id"])
                stats, pubs, once, publish_calls = await inspect(s, jobs[i])
                ok = (final["status"] == "TIMED_OUT" and final.get("reason") == "deadline_exceeded"
                      and pubs == 0 and publish_calls == 0 and once
                      and late.outcome == "late"
                      and stats["workflow_task_failed"] == 0 and stats["terminal_events"] == 1)
                return {"scenario": scenario, "run": i, "job_id": jobs[i],
                        "same_approval_and_deadline": True, "ack": f"{late.status}:{late.outcome}",
                        "state": final["status"], "steps_once": once, "publications": pubs,
                        "resume_s": round(t_done, 3), "workflow_task_failed":
                        stats["workflow_task_failed"], "terminal_events": stats["terminal_events"],
                        "ok": bool(ok), "error": ""}
            except Exception as e:
                return {"scenario": scenario, "run": i, "ok": False,
                        "error": f"{type(e).__name__}: {e}"}

        return list(await asyncio.gather(*[one(i) for i in range(n)]))


async def main(n):
    started = time.time()
    rows = await resume_then_approve(n)
    print(f"restart_then_approve: ok {sum(r['ok'] for r in rows)}/{n}", flush=True)
    rows2 = await deadline_passes_while_down(n)
    print(f"deadline_passes_while_down: ok {sum(r['ok'] for r in rows2)}/{n}", flush=True)
    df = save_rows("part2_restart_runs", rows + rows2)
    summ = (df.groupby("scenario", sort=False)
              .agg(n=("ok", "size"), ok=("ok", "sum"),
                   resume_p50_s=("resume_s", lambda x: round(x.quantile(0.5), 3)),
                   resume_p95_s=("resume_s", lambda x: round(x.quantile(0.95), 3)),
                   resume_max_s=("resume_s", "max"),
                   publications=("publications", "sum"),
                   task_failures=("workflow_task_failed", "sum")).reset_index())
    md = (f"# Part 2: worker restart while waiting (simulator, N={n} per scenario)\n\n"
          f"Total time {time.time() - started:.0f} s. `resume_s` is the time from the worker "
          f"becoming ready to the first answered status query "
          f"(restart_then_approve) or to the terminal state (deadline_passes_while_down).\n\n"
          f"{to_markdown(summ)}\n")
    save_markdown("part2_restart_summary", md)
    print(summ.to_string(index=False))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--n", type=int, default=10)
    args = parser.parse_args()
    asyncio.run(main(args.n))