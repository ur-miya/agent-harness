import argparse
import asyncio
import dataclasses
import itertools
import json
import os
import platform
import random
import time
from datetime import timedelta
from importlib import metadata

import pandas as pd

from experiments import part3_analysis as analysis
from experiments.lib2 import RESULTS, save_markdown, save_rows, stack
from experiments.part3_workload import (STEPS_WITH_LATENCY, Arrival, WorkloadSpec, make_arrivals,
                                        parse_arm)
from harness.config import TASK_QUEUE
from harness.scheduler.dispatcher import (DISPATCHER_ID, DispatcherConfig, DispatcherWorkflow,
                                          ensure_dispatcher)
from harness.workflows.job import JobResult


async def wait_dispatcher_ready(client, policy: str, timeout: float = 30.0) -> None:
    handle = client.get_workflow_handle(DISPATCHER_ID)
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        try:
            st = await handle.query(DispatcherWorkflow.get_stats)
            if st["policy"] == policy and st["generation"] == 0 and st["active"] == st["queued"] == 0:
                # The API admits jobs from statistics it polls once per second: give it time to
                # see the new limits, otherwise the first jobs are judged by the previous run.
                await asyncio.sleep(2.5)
                return
        except Exception:
            pass
        await asyncio.sleep(0.2)
    raise TimeoutError("the new dispatcher did not become ready")


async def read_stats(client, tenants: list[str], t0: float) -> dict:
    handle = client.get_workflow_handle(DISPATCHER_ID)
    asked = time.time()
    st = await handle.query(DispatcherWorkflow.get_stats, rpc_timeout=timedelta(seconds=3))
    row = {"t": round(asked - t0, 3), "queued": st["queued"], "active": st["active"],
           "oldest_age_s": st["oldest_queued_age_s"], "generation": st["generation"]}
    for tenant in tenants:
        row[f"cost:{tenant}"] = st["granted_cost_s"].get(tenant, 0.0)
        row[f"q:{tenant}"] = st["queued_by_tenant"].get(tenant, 0)
        row[f"a:{tenant}"] = st["active_by_tenant"].get(tenant, 0)
    return row


async def sampler(client, tenants, t0, stop: asyncio.Event, out: list, tag: dict) -> None:
    while not stop.is_set():
        started = time.time()
        try:
            out.append({**tag, **await read_stats(client, tenants, t0)})
        except Exception:
            pass
        try:
            await asyncio.wait_for(stop.wait(), timeout=max(0.0, 1.0 - (time.time() - started)))
        except asyncio.TimeoutError:
            pass


async def submit(s, spec, arm, seed, a, t0, tag: str) -> dict:
    await asyncio.sleep(max(0.0, t0 + a.at_s - time.time()))
    cls = spec.classes[a.cls]
    body = {"tenant_id": a.tenant, "idempotency_key": f"p3-{tag}-{arm.replace('+', '_')}-s{seed}-{a.idx}",
            "deadline_seconds": cls.deadline_s,
            "params": {"scheduled": True, "approval_mode": "never",
                       "sim": {"seed": seed * 1000 + a.idx, "latency_s": cls.latency_s,
                               "latency_jitter_s": cls.jitter_s}}}
    sent = time.time()
    rec = {"arm": arm, "seed": seed, "idx": a.idx, "tenant": a.tenant, "cls": a.cls,
           "phase": a.phase, "planned_s": a.at_s, "submitted_s": round(sent - t0, 3),
           "deadline_s": cls.deadline_s, "accepted": False, "job_id": "", "reject_reason": "",
           "state": "REJECTED", "reason": "", "slot_wait_s": None, "first_wait_s": None,
           "n_waits": 0, "started_s": None, "finished_s": None, "latency_s": None}
    try:
        r = await s.api.http.post("/jobs", json=body)
        rec["http_status"] = r.status_code
        rec["api_rtt_s"] = round(time.time() - sent, 4)
        if r.status_code == 201:
            rec.update(accepted=True, job_id=r.json()["job_id"], state="PENDING")
        elif r.status_code == 429:
            rec["reject_reason"] = r.json()["detail"]["reason"]
        else:
            rec["reject_reason"] = f"http_{r.status_code}"
    except Exception as e:
        rec["http_status"] = 0
        rec["reject_reason"] = f"{type(e).__name__}"
    return rec


async def collect(s, rec: dict, t0: float) -> dict:
    if not rec["accepted"]:
        return rec
    handle = s.client.get_workflow_handle(rec["job_id"], result_type=JobResult)
    try:
        res = await asyncio.wait_for(handle.result(), rec["deadline_s"] + 180)
        desc = await handle.describe()
        rec.update(state=res.state, reason=res.reason, slot_wait_s=res.slot_wait_s,
                   first_wait_s=res.slot_waits[0] if res.slot_waits else None,
                   n_waits=len(res.slot_waits), started_s=desc.start_time.timestamp() - t0,
                   finished_s=desc.close_time.timestamp() - t0,
                   latency_s=(desc.close_time - desc.start_time).total_seconds(),
                   deadline_overshoot_s=res.deadline_overshoot_s)
    except Exception as e:
        rec.update(state="ERROR", reason=f"{type(e).__name__}: {e}")
    return rec


async def run_one(s, spec: WorkloadSpec, arm: str, seed: int, args) -> tuple[list, list]:
    policy, cap = parse_arm(arm)
    cfg = DispatcherConfig(
        policy=policy, max_active=spec.max_active,
        max_active_per_tenant=cap or args.tenant_cap or None,
        max_queued=args.max_queued, max_queued_per_tenant=args.max_queued_tenant,
        quantum_s=args.quantum, aging_s=30.0)
    await ensure_dispatcher(s.client, cfg, TASK_QUEUE, replace=True)
    await wait_dispatcher_ready(s.client, policy)
    tenants = list(spec.tenants)
    arrivals = make_arrivals(spec, seed)
    t0 = time.time() + 1.0
    stop, samples = asyncio.Event(), []
    watcher = asyncio.create_task(sampler(s.client, tenants, t0, stop, samples,
                                          {"arm": arm, "seed": seed}))
    records = await asyncio.gather(*[submit(s, spec, arm, seed, a, t0, args.tag) for a in arrivals])
    sem = asyncio.Semaphore(25)

    async def limited(rec):
        async with sem:
            return await collect(s, rec, t0)

    rows = await asyncio.gather(*[limited(r) for r in records])
    stop.set()
    await watcher
    try:
        samples.append({"arm": arm, "seed": seed, **await read_stats(s.client, tenants, t0)})
    except Exception:
        pass
    return list(rows), samples


async def calibrate(s, spec: WorkloadSpec, args) -> None:
    """Measure the real capacity with a closed loop: keep K jobs in the system for a fixed time.

    A closed loop is stationary (a new job enters when one finishes), so the completion rate in the
    middle of the run is the capacity for this class mix. Deadlines are disabled so that nothing
    expires while queued, and the policy is FIFO with no admission limits.
    """
    k = args.calibration_concurrency
    cfg = DispatcherConfig(policy="fifo", max_active=spec.max_active, max_active_per_tenant=None,
                           max_queued=100 * k, max_queued_per_tenant=100 * k, quantum_s=args.quantum)
    await ensure_dispatcher(s.client, cfg, TASK_QUEUE, replace=True)
    await wait_dispatcher_ready(s.client, "fifo")
    cal = dataclasses.replace(spec, classes={
        n: dataclasses.replace(c, deadline_s=3600) for n, c in spec.classes.items()})
    rng, counter = random.Random(999), itertools.count()
    t0 = time.time()
    duration = args.calibration_s
    finished: list[tuple[float, float]] = []
    failures: list[str] = []

    async def worker() -> None:
        while time.time() < t0 + duration:
            a = Arrival(next(counter), 0.0, "calibration",
                        rng.choices(list(cal.tenants), list(cal.tenants.values()))[0],
                        rng.choices(list(cal.mix), list(cal.mix.values()))[0])
            rec = await collect(s, await submit(s, cal, "calibration", 999, a, t0, args.tag), t0)
            if rec["state"] == "SUCCEEDED":
                finished.append((rec["finished_s"], cal.classes[a.cls].work_s))
            else:
                failures.append(rec["reject_reason"] or rec["state"])

    await asyncio.gather(*[worker() for _ in range(k)])
    if failures:
        raise RuntimeError(f"{len(failures)} calibration jobs did not succeed: {failures[:5]}")
    warm = 0.25 * duration
    window = [(t, w) for t, w in finished if warm <= t <= duration]
    capacity = len(window) / (duration - warm)
    mean_work = sum(w for _, w in window) / len(window)
    per_job = spec.max_active / capacity
    overhead = max(0.0, (per_job - mean_work) / (STEPS_WITH_LATENCY + 1))
    result = {"jobs_in_window": len(window), "window_s": duration - warm,
              "capacity_jobs_per_s": round(capacity, 3), "slot_seconds_per_job": round(per_job, 2),
              "nominal_work_s": round(mean_work, 2), "overhead_per_step_s": round(overhead, 3),
              "concurrency": k, "scale": args.scale}
    (RESULTS / "part3_calibration.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
    print("calibration:", json.dumps(result), flush=True)


SHARE_CONFIGS = [
    ("fifo", "fifo", {}),
    ("fair-equal", "fair", {}),
    ("fair-weighted", "fair", {"noisy": 1.0, "quiet-b": 2.0, "quiet-c": 4.0}),
]


async def run_shares(s, spec: WorkloadSpec, args, label: str, policy: str, weights: dict) -> tuple:
    """Closed loop with a fixed number of jobs per tenant: every tenant is always backlogged."""
    tenants = list(spec.tenants)
    conc = dict(zip(tenants, (int(x) for x in args.share_concurrency.split(","))))
    cfg = DispatcherConfig(policy=policy, max_active=spec.max_active, max_active_per_tenant=None,
                           max_queued=10**5, max_queued_per_tenant=10**5, quantum_s=args.quantum,
                           weights=weights)
    await ensure_dispatcher(s.client, cfg, TASK_QUEUE, replace=True)
    await wait_dispatcher_ready(s.client, policy)
    cal = dataclasses.replace(spec, classes={
        n: dataclasses.replace(c, deadline_s=3600) for n, c in spec.classes.items()})
    counter = itertools.count()
    t0, duration = time.time(), args.shares_s
    stop, samples = asyncio.Event(), []
    watcher = asyncio.create_task(sampler(s.client, tenants, t0, stop, samples,
                                          {"arm": label, "seed": 0}))
    finished: list[tuple[str, float, float]] = []
    failures: list[str] = []

    async def worker(tenant: str, n: int) -> None:
        rng = random.Random(f"{label}-{tenant}-{n}")
        while time.time() < t0 + duration:
            a = Arrival(next(counter), 0.0, "shares", tenant,
                        rng.choices(list(cal.mix), list(cal.mix.values()))[0])
            rec = await collect(s, await submit(s, cal, label, 998, a, t0, args.tag), t0)
            if rec["state"] == "SUCCEEDED":
                finished.append((tenant, rec["finished_s"], cal.classes[a.cls].work_s))
            else:
                failures.append(rec["reject_reason"] or rec["state"])

    await asyncio.gather(*[worker(t, n) for t in tenants for n in range(conc[t])])
    stop.set()
    await watcher
    if failures:
        raise RuntimeError(f"{len(failures)} jobs did not succeed in {label}: {failures[:5]}")
    warm = 0.25 * duration
    granted = analysis.window_shares(pd.DataFrame(samples), tenants, warm, duration)
    in_window = [(t, w) for t, ft, w in finished if warm <= ft <= duration]
    work = {t: sum(w for tt, w in in_window if tt == t) for t in tenants}
    jobs_done = {t: sum(1 for tt, _ in in_window if tt == t) for t in tenants}
    total_work = sum(work.values()) or 1.0
    weight_sum = sum(weights.get(t, 1.0) for t in tenants)
    conc_sum = sum(conc.values())
    rows = [{"config": label, "policy": policy, "tenant": t, "weight": weights.get(t, 1.0),
             "concurrency": conc[t],
             "expected_share": weights.get(t, 1.0) / weight_sum if policy == "fair"
             else conc[t] / conc_sum,
             "granted_share": granted[t], "completed_share": work[t] / total_work,
             "completed_jobs": jobs_done[t]} for t in tenants]
    return rows, samples


async def main(args) -> None:
    args.tag = time.strftime("%m%d%H%M%S")          # keeps idempotency keys unique per invocation
    spec = WorkloadSpec(max_active=args.max_active).scaled(args.scale)
    warm_spec = WorkloadSpec(max_active=args.max_active).scaled(0.1)
    if args.calibrate:
        async with stack() as s:
            await run_one(s, warm_spec, "fair", 0, args)
            await calibrate(s, spec, args)
        return
    if args.shares:
        meta = {"started": time.strftime("%Y-%m-%d %H:%M:%S"), "window_s": args.shares_s,
                "max_active": spec.max_active, "quantum_s": args.quantum,
                "jobs_per_tenant": args.share_concurrency, "tenants": list(spec.tenants),
                "mix": spec.mix}
        rows: list[dict] = []
        async with stack() as s:
            await run_one(s, warm_spec, "fair", 0, args)
            for label, policy, weights in SHARE_CONFIGS:
                config_rows, _ = await run_shares(s, spec, args, label, policy, weights)
                rows += config_rows
                save_rows("part3_shares_rows", rows)
                print(f"{label}: done", flush=True)
        text = analysis.shares_report(rows, meta)
        save_markdown("part3_shares_summary", text)
        print(text, flush=True)
        return
    spec = dataclasses.replace(spec.with_deadlines(args.deadline_scale), overhead_s=args.overhead_s)
    seeds = [int(x) for x in args.seeds.split(",")]
    arms = args.arms.split(",")
    for arm in arms:
        parse_arm(arm)                                   # fail early on a typo
    meta = {
        "started": time.strftime("%Y-%m-%d %H:%M:%S"), "seeds": seeds, "arms": arms,
        "scale": args.scale, "deadline_scale": args.deadline_scale, "max_active": spec.max_active,
        "max_queued": args.max_queued, "max_queued_per_tenant": args.max_queued_tenant,
        "tenant_cap": args.tenant_cap or None, "quantum_s": args.quantum,
        "overhead_s": args.overhead_s, "tenants": spec.tenants, "mix": spec.mix,
        "merged_with": args.merge_with or None, "temporalio": metadata.version("temporalio"),
        "python": platform.python_version(), "platform": platform.platform(),
        "cpus": os.cpu_count(),
    }
    job_rows: list[dict] = []
    sample_rows: list[dict] = []
    async with stack() as s:
        # warm-up: the first jobs after start-up are slower (imports, connection pools); discard them
        await run_one(s, warm_spec, "fair", 0, args)
        for i, seed in enumerate(seeds):
            for arm in (arms if i % 2 == 0 else arms[::-1]):   # alternate the order between seeds
                began = time.time()
                rows, samples = await run_one(s, spec, arm, seed, args)
                job_rows += rows
                sample_rows += samples
                save_rows(f"{args.out}_jobs", job_rows)
                save_rows(f"{args.out}_samples", sample_rows)
                done = sum(1 for r in rows if r["state"] == "SUCCEEDED")
                print(f"seed {seed} {arm}: {len(rows)} submitted, {done} succeeded, "
                      f"{sum(1 for r in rows if not r['accepted'])} rejected, "
                      f"{time.time() - began:.0f} s", flush=True)
    jobs, samples = pd.DataFrame(job_rows), pd.DataFrame(sample_rows)
    for prefix in [p for p in args.merge_with.split(",") if p]:
        jobs = pd.concat([pd.read_csv(RESULTS / f"{prefix}_jobs.csv"), jobs], ignore_index=True)
        samples = pd.concat([pd.read_csv(RESULTS / f"{prefix}_samples.csv"), samples],
                            ignore_index=True)
    jobs["reject_reason"] = jobs["reject_reason"].fillna("")
    meta["spec"] = dataclasses.asdict(spec)
    (RESULTS / f"{args.out}_meta.json").write_text(json.dumps(meta, indent=2, default=str),
                                                   encoding="utf-8")
    text = analysis.report(jobs, samples, spec, {k: v for k, v in meta.items() if k != "spec"})
    save_markdown(f"{args.out}_summary", text)
    print(text, flush=True)
    chart_prefix = "part3" if args.out == "part3_load" else args.out
    print("charts:", analysis.charts(jobs, samples, spec, RESULTS, prefix=chart_prefix))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--seeds", default="101,102,103")
    parser.add_argument("--arms", default="fifo,fair")
    parser.add_argument("--scale", type=float, default=1.0, help="multiplies all times")
    parser.add_argument("--max-active", type=int, default=16)
    parser.add_argument("--max-queued", type=int, default=60)
    parser.add_argument("--max-queued-tenant", type=int, default=20)
    parser.add_argument("--quantum", type=float, default=5.0)
    parser.add_argument("--tenant-cap", type=int, default=0, help="0 = no per-tenant cap")
    parser.add_argument("--calibrate", action="store_true",
                        help="measure real capacity and per-step overhead, then exit")
    parser.add_argument("--calibration-concurrency", type=int, default=48,
                        help="jobs kept in the system during calibration")
    parser.add_argument("--calibration-s", type=float, default=150.0,
                        help="length of the calibration window, seconds")
    parser.add_argument("--out", default="part3_load", help="prefix of the result files")
    parser.add_argument("--merge-with", default="",
                        help="comma-separated prefixes of earlier runs (same workload) to add")
    parser.add_argument("--deadline-scale", type=float, default=1.0,
                        help="multiplies the class deadlines (0.5 = twice as strict)")
    parser.add_argument("--shares", action="store_true",
                        help="closed-loop experiment: work shares with equal and unequal weights")
    parser.add_argument("--shares-s", type=float, default=150.0)
    parser.add_argument("--share-concurrency", default="36,18,12",
                        help="jobs kept in the system for noisy, quiet-b, quiet-c")
    parser.add_argument("--overhead-s", type=float, default=0.0,
                        help="measured slot overhead per step (from --calibrate), sets the load levels")
    asyncio.run(main(parser.parse_args()))