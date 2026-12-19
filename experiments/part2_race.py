import argparse
import asyncio
import json
import random
import time
from datetime import datetime

import pandas as pd

from experiments.lib import publisher_counts
from experiments.lib2 import (history_stats, is_status, is_waiting, save_markdown, save_rows,
                              stack, to_markdown, unique_key, wait_for_view)

TENANT = "exp-race"
SIM = {"seed": 42, "latency_s": 0.05}
TERMINAL = is_status("SUCCEEDED", "FAILED", "CANCELLED", "TIMED_OUT")


async def sleep_until(t: float) -> None:
    await asyncio.sleep(max(0.0, t - time.time()))


async def new_job(s, tag, deadline_s, sim):
    params = {"approval_mode": "always", "sim": sim}
    return await s.api.create(TENANT, unique_key(tag), deadline_s, params)


async def race_approve_cancel(s, run, offset, gap):
    sim = {**SIM, "inter_step_delay_s": 0.3} if gap else SIM
    job = await new_job(s, "r1", 600, sim)
    view = await wait_for_view(s.api, job, is_waiting)
    base = time.time() + 0.1

    async def approve():
        await sleep_until(base + max(0.0, -offset))
        return await s.api.approve(job, f"{job}:a", view["approval_id"])

    async def cancel():
        await sleep_until(base + max(0.0, offset))
        return await s.api.cancel(job)

    a, c = await asyncio.gather(approve(), cancel())
    final = await wait_for_view(s.api, job, TERMINAL, timeout=60)
    return job, {"approve": a, "cancel": c}, final, {
        "offset_s": round(c.t_sent - a.t_sent, 4)}


async def race_approve_deadline(s, run, offset):
    job = await new_job(s, "r3", 6, SIM)
    view = await wait_for_view(s.api, job, is_waiting)
    deadline_ts = datetime.fromisoformat(view["deadline_at"]).timestamp()
    await sleep_until(deadline_ts + offset)
    a = await s.api.approve(job, f"{job}:a", view["approval_id"])
    final = await wait_for_view(s.api, job, TERMINAL, timeout=60)
    return job, {"approve": a}, final, {"offset_s": round(a.t_sent - deadline_ts, 4)}


async def batched_race(s, n):
    sim = {**SIM, "inter_step_delay_s": 3.0}
    jobs = await asyncio.gather(*[new_job(s, "r2", 600, sim) for _ in range(n)])
    views = await asyncio.gather(*[wait_for_view(s.api, j, is_waiting) for j in jobs])
    s.workers[-1].kill()
    await asyncio.sleep(1.0)
    pending = []
    for i, (job, view) in enumerate(zip(jobs, views)):
        order = ["approve", "cancel"] if i % 2 == 0 else ["cancel", "approve"]
        tasks = {}
        for kind in order:
            coro = (s.api.approve(job, f"{job}:a", view["approval_id"]) if kind == "approve"
                    else s.api.cancel(job))
            tasks[kind] = asyncio.create_task(coro)
        pending.append((job, "-".join(order), tasks))
    await asyncio.sleep(1.0)
    await s.start_worker()
    out = []
    for job, order, tasks in pending:
        replies = {k: await t for k, t in tasks.items()}
        final = await wait_for_view(s.api, job, TERMINAL, timeout=90)
        out.append((job, replies, final, {"order": order}))
    return out


def judge(family, replies, final, published):
    state = final["status"]
    a = replies["approve"].outcome
    c = replies["cancel"].outcome if "cancel" in replies else None
    if family.startswith("approve_vs_cancel"):
        if c == "late":
            rule = state == "SUCCEEDED" and a == "applied"
        elif c == "applied" and published:
            rule = state == "SUCCEEDED" and final.get("cancel_effect") == "ignored_publication_completed"
        elif c == "applied":
            rule = state == "CANCELLED" and final.get("cancel_effect") == "cancelled"
        else:
            rule = False
        if a == "late":
            rule = rule and state == "CANCELLED"
    elif family == "approve_vs_deadline":
        if a == "applied":
            rule = state in ("SUCCEEDED", "TIMED_OUT")
        elif a == "late":
            rule = state == "TIMED_OUT"
        else:
            rule = False
        if state == "TIMED_OUT":
            rule = rule and not published and final.get("reason") == "deadline_exceeded"
    else:  # batched: both events are delivered in one workflow task
        rule = (state == "CANCELLED" and not published and c == "applied"
                and a in ("applied", "late"))
    return rule


async def evaluate(s, family, run, job, replies, final, extra):
    stats = await history_stats(s.client, job)
    published = "publish_report" in stats["activity_scheduled"]
    pubs, _ = await asyncio.to_thread(publisher_counts, job)
    state = final["status"]
    a = replies["approve"].outcome
    approval_recorded = any(e["event"] == "approval_decision"
                            for e in final.get("event_latencies", []))
    rule_ok = judge(family, replies, final, published)
    base_ok = (stats["workflow_task_failed"] == 0 and stats["terminal_events"] == 1
               and (state == "SUCCEEDED") == published and pubs == int(published))
    return {
        "family": family, "run": run, "job_id": job, **extra, "state": state,
        "reason": final.get("reason", ""), "cancel_effect": final.get("cancel_effect", ""),
        "approve_reply": f"{replies['approve'].status}:{a}",
        "cancel_reply": (f"{replies['cancel'].status}:{replies['cancel'].outcome}"
                         if "cancel" in replies else ""),
        "publication_started": published, "logical_publications": pubs,
        "priority_evidence": bool(a == "applied" and state in ("CANCELLED", "TIMED_OUT")
                                  and not approval_recorded),
        "workflow_task_failed": stats["workflow_task_failed"],
        "terminal_events": stats["terminal_events"],
        "rule_ok": rule_ok, "ok": bool(rule_ok and base_ok), "error": "",
    }


async def guarded(coro_fn, s, family, run):
    try:
        job, replies, final, extra = await coro_fn()
        return await evaluate(s, family, run, job, replies, final, extra)
    except Exception as e:
        return {"family": family, "run": run, "ok": False, "error": f"{type(e).__name__}: {e}"}


def bins(df, edges, label):
    d = df.dropna(subset=["offset_s"]).copy()
    d["range"] = pd.cut(d["offset_s"], bins=edges, include_lowest=True).astype(str)
    out = (d.groupby("range", sort=False)
             .agg(n=("state", "size"),
                  succeeded=("state", lambda x: int((x == "SUCCEEDED").sum())),
                  cancelled=("state", lambda x: int((x == "CANCELLED").sum())),
                  timed_out=("state", lambda x: int((x == "TIMED_OUT").sum())),
                  rule_ok=("ok", "sum")).reset_index())
    out.insert(0, "offset", label)
    return out.sort_values("range", key=lambda r: r.str.extract(r"\(?\[?(-?[\d.]+)")[0].astype(float))


async def main(n: int, seed: int):
    started = time.time()
    rng = random.Random(seed)
    off_gap = [rng.uniform(-0.15, 1.6) for _ in range(n)]
    off_deadline = [rng.uniform(-0.25, 0.25) for _ in range(n)]
    off_nogap = [rng.uniform(-0.1, 0.3) for _ in range(n)]
    sem = asyncio.Semaphore(10)
    rows = []

    async def limited(fn, *a):
        async with sem:
            return await fn(*a)

    async with stack(api_env={"EVENT_RPC_TIMEOUT_S": "90"}) as s:
        for family, offsets, gap in (("approve_vs_cancel_gap", off_gap, True),
                                     ("approve_vs_cancel_nogap", off_nogap, False)):
            res = await asyncio.gather(*[limited(
                guarded, (lambda i=i, o=offsets, g=gap: race_approve_cancel(s, i, o[i], g)),
                s, family, i) for i in range(n)])
            rows += res
            print(f"{family}: ok {sum(1 for r in res if r['ok'])}/{n}", flush=True)
        r3 = await asyncio.gather(*[limited(
            guarded, (lambda i=i: race_approve_deadline(s, i, off_deadline[i])),
            s, "approve_vs_deadline", i) for i in range(n)])
        rows += r3
        print(f"approve_vs_deadline: ok {sum(1 for r in r3 if r['ok'])}/{n}", flush=True)
        try:
            batch = await batched_race(s, 10)
            r2 = [await guarded((lambda b=b: asyncio.sleep(0, result=b)), s,
                                "batched_same_task", i) for i, b in enumerate(batch)]
        except Exception as e:
            r2 = [{"family": "batched_same_task", "run": 0, "ok": False,
                   "error": f"{type(e).__name__}: {e}"}]
        rows += r2
        print(f"batched_same_task: ok {sum(1 for r in r2 if r['ok'])}/{len(r2)}", flush=True)

    df = save_rows("part2_race_runs", rows)
    fam = (df.groupby("family", sort=False)
             .agg(n=("ok", "size"), ok=("ok", "sum"),
                  succeeded=("state", lambda x: int((x == "SUCCEEDED").sum())),
                  cancelled=("state", lambda x: int((x == "CANCELLED").sum())),
                  timed_out=("state", lambda x: int((x == "TIMED_OUT").sum())),
                  priority_evidence=("priority_evidence", "sum"),
                  task_failures=("workflow_task_failed", "sum")).reset_index())
    t_gap = bins(df[df["family"] == "approve_vs_cancel_gap"],
                 [-0.2, 0.0, 0.5, 0.9, 1.1, 1.3, 1.7], "cancel minus approve, with pause (s)")
    t_nogap = bins(df[df["family"] == "approve_vs_cancel_nogap"],
                   [-0.15, -0.03, 0.03, 0.1, 0.2, 0.35], "cancel minus approve, no pause (s)")
    t_dl = bins(df[df["family"] == "approve_vs_deadline"], [-0.3, -0.1, 0.0, 0.1, 0.3],
                "approve minus deadline (s)")
    md = (f"# Part 2: race resolution (simulator, seed={seed}, n={n} per random family)\n\n"
          f"Total time {time.time() - started:.0f} s. `ok` means that the outcome follows the "
          f"documented rule and that history shows no failed workflow task and exactly one "
          f"terminal event. The 0.3 s pause between steps lasts about 1 s in practice: "
          f"timers shorter than a second fire after roughly one second on this Temporal "
          f"server.\n\n## Families\n\n{to_markdown(fam)}\n\n"
          f"## Approve vs cancel, with pause between steps\n\n{to_markdown(t_gap)}\n\n"
          f"## Approve vs cancel, without pause\n\n{to_markdown(t_nogap)}\n\n"
          f"## Approve vs deadline\n\n{to_markdown(t_dl)}\n")
    save_markdown("part2_race_summary", md)
    print(fam.to_string(index=False))
    print(t_gap.to_string(index=False))
    print(t_nogap.to_string(index=False))
    print(t_dl.to_string(index=False))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--n", type=int, default=50)
    parser.add_argument("--seed", type=int, default=7)
    args = parser.parse_args()
    asyncio.run(main(args.n, args.seed))