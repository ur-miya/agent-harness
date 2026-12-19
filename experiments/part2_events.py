import asyncio
import json
import platform
import time
from collections import Counter
from datetime import datetime, timezone
from importlib import metadata

import pandas as pd

from experiments.lib import RESULTS, publisher_counts
from experiments.lib2 import (history_stats, is_status, is_waiting, latency_summary, pm,
                              save_markdown, save_rows, stack, to_markdown, unique_key,
                              wait_for_view)

N = 10
TENANT = "exp-events"
SIM = {"seed": 42, "latency_s": 0.05}
GAP = {**SIM, "inter_step_delay_s": 3.0}
DEADLINE_S = 15
TERMINAL = is_status("SUCCEEDED", "FAILED", "CANCELLED", "TIMED_OUT")


async def new_job(s, tag, deadline_s=600, sim=SIM):
    params = {"approval_mode": "always", "sim": sim}
    return await s.api.create(TENANT, unique_key(tag), deadline_s, params)


async def approve_on_time(s):
    job = await new_job(s, "s1")
    view = await wait_for_view(s.api, job, is_waiting)
    reply = await s.api.approve(job, f"{job}:ev1", view["approval_id"])
    await wait_for_view(s.api, job, TERMINAL)
    return job, [reply], {}


async def deadline_no_approval(s):
    started = time.time()
    job = await new_job(s, "s2", DEADLINE_S)
    await wait_for_view(s.api, job, is_waiting)
    await wait_for_view(s.api, job, is_status("TIMED_OUT"), timeout=60)
    return job, [], {"timeout_lag_s": round(time.time() - started - DEADLINE_S, 3)}


async def duplicate_delivery(s):
    job = await new_job(s, "s3", sim=GAP)
    view = await wait_for_view(s.api, job, is_waiting)
    replies = [await s.api.approve(job, f"{job}:ev1", view["approval_id"]) for _ in range(3)]
    await wait_for_view(s.api, job, TERMINAL)
    return job, replies, {}


async def late_after_timeout(s):
    job = await new_job(s, "s4a", DEADLINE_S)
    view = await wait_for_view(s.api, job, is_waiting)
    before = await wait_for_view(s.api, job, is_status("TIMED_OUT"), timeout=60)
    reply = await s.api.approve(job, f"{job}:late", view["approval_id"])
    return job, [reply], {"state_before_late": before["status"]}


async def late_after_cancel(s):
    job = await new_job(s, "s4b")
    view = await wait_for_view(s.api, job, is_waiting)
    cancel = await s.api.cancel(job)
    before = await wait_for_view(s.api, job, is_status("CANCELLED"))
    late_approve = await s.api.approve(job, f"{job}:late", view["approval_id"])
    late_cancel = await s.api.cancel(job)
    return job, [cancel, late_approve, late_cancel], {"state_before_late": before["status"]}


async def inappropriate_state(s):
    job = await new_job(s, "s5", sim=GAP)
    not_applicable = await s.api.approve(job, f"{job}:na", "unknown-approval")
    view = await wait_for_view(s.api, job, is_waiting)
    stale = await s.api.approve(job, f"{job}:stale", f"{job}:appr:99")
    applied = await s.api.approve(job, f"{job}:ok", view["approval_id"])
    await wait_for_view(s.api, job, TERMINAL)
    return job, [not_applicable, stale, applied], {}


SPECS = {
    "approve_on_time": dict(fn=approve_on_time, state="SUCCEEDED", pubs=1,
                            outcomes=["200:applied"]),
    "deadline_no_approval": dict(fn=deadline_no_approval, state="TIMED_OUT", pubs=0,
                                 outcomes=[]),
    "duplicate_delivery": dict(fn=duplicate_delivery, state="SUCCEEDED", pubs=1,
                               outcomes=["200:applied", "200:duplicate", "200:duplicate"]),
    "late_after_timeout": dict(fn=late_after_timeout, state="TIMED_OUT", pubs=0,
                               outcomes=["409:late"]),
    "late_after_cancel": dict(fn=late_after_cancel, state="CANCELLED", pubs=0,
                              outcomes=["200:applied", "409:late", "409:late"]),
    "inappropriate_state": dict(fn=inappropriate_state, state="SUCCEEDED", pubs=1,
                                outcomes=["200:not_applicable", "200:stale", "200:applied"]),
}


async def finalize(s, name, run, spec, job, replies, extra):
    view = await s.api.get(job)
    stats = await history_stats(s.client, job)
    pubs, _ = await asyncio.to_thread(publisher_counts, job)
    outcomes = [f"{r.status}:{r.outcome}" for r in replies]
    applied = [r for r in replies if r.outcome == "applied"]
    lat = (view.get("event_latencies") or [None])[0]
    before = extra.get("state_before_late")
    ok = (view["status"] == spec["state"] and outcomes == spec["outcomes"]
          and pubs == spec["pubs"] and stats["workflow_task_failed"] == 0
          and stats["terminal_events"] == 1 and before in (None, view["status"]))
    return {
        "scenario": name, "run": run, "job_id": job, "state": view["status"],
        "reason": view.get("reason", ""), "outcomes": " ".join(outcomes),
        "expected_outcomes": " ".join(spec["outcomes"]),
        "logical_publications": pubs, "expected_publications": spec["pubs"],
        "workflow_task_failed": stats["workflow_task_failed"],
        "terminal_events": stats["terminal_events"],
        "updates_accepted": stats["updates_accepted"],
        "activities_scheduled": json.dumps(stats["activity_scheduled"], sort_keys=True),
        "latency_event": lat["event"] if lat else None,
        "latency_wf_s": lat["latency_s"] if lat else None,
        "ack_rtt_s": round(applied[0].rtt_s, 4) if applied else None,
        "deadline_overshoot_s": view.get("deadline_overshoot_s"),
        "timeout_lag_s": extra.get("timeout_lag_s"),
        "state_before_late": before, "ok": ok, "error": "",
    }


async def one_run(s, name, run, spec):
    try:
        job, replies, extra = await spec["fn"](s)
        return await finalize(s, name, run, spec, job, replies, extra)
    except Exception as e:  # keep the experiment going; the failure is recorded
        return {"scenario": name, "run": run, "ok": False, "error": f"{type(e).__name__}: {e}"}


def summarize(df: pd.DataFrame) -> pd.DataFrame:
    out = []
    for name, d in df.groupby("scenario", sort=False):
        out.append({
            "scenario": name, "n": len(d), "ok": f"{int(d['ok'].sum())}/{len(d)}",
            "state": ", ".join(f"{k} x{v}" for k, v in d["state"].value_counts().items()),
            "outcomes": d["outcomes"].mode().iat[0] if d["outcomes"].notna().any() else "-",
            "publications": pm(d["logical_publications"]),
            "timeout_lag_s": pm(d["timeout_lag_s"]),
            "overshoot_s": pm(d["deadline_overshoot_s"]),
        })
    return pd.DataFrame(out)


def totals(df: pd.DataFrame, api_counters: dict) -> pd.DataFrame:
    tokens = Counter(t for row in df["outcomes"].dropna() for t in row.split())
    rows = [
        ("duplicate events (API replies)", tokens["200:duplicate"]),
        ("late events (HTTP 409)", tokens["409:late"]),
        ("stale events", tokens["200:stale"]),
        ("not_applicable events", tokens["200:not_applicable"]),
        ("applied events", tokens["200:applied"]),
        ("workflow task failures (invalid transitions)", int(df["workflow_task_failed"].sum())),
        ("runs with changed or repeated terminal state",
         int((df["terminal_events"] != 1).sum() + df["state_before_late"].notna().sum()
             - (df["state_before_late"] == df["state"]).sum())),
        ("failed runs", int((~df["ok"].astype(bool)).sum())),
    ]
    for key in ("duplicate", "late", "stale", "not_applicable", "applied"):
        rows.append((f"Prometheus harness_events_total outcome={key}",
                     int(api_counters.get(key, 0))))
    return pd.DataFrame(rows, columns=["metric", "value"])


def latency_table(df: pd.DataFrame) -> pd.DataFrame:
    rows = []
    for event, d in df.dropna(subset=["latency_wf_s"]).groupby("latency_event"):
        for col, label in (("latency_wf_s", "workflow (receipt -> transition)"),
                           ("ack_rtt_s", "client round trip (HTTP ack)")):
            vals = [v for v in d[col].dropna().tolist()]
            rows.append({"event": event, "measure": label, **latency_summary(vals)})
    return pd.DataFrame(rows)


def write_environment() -> dict:
    env = {"timestamp": datetime.now(timezone.utc).isoformat(), "python": platform.python_version(),
           "platform": platform.platform(), "repeats_per_scenario": N, "sim": SIM,
           "gap_sim": GAP, "deadline_s": DEADLINE_S,
           "packages": {p: metadata.version(p) for p in ("temporalio", "fastapi", "pydantic")}}
    (RESULTS / "part2_environment.json").write_text(json.dumps(env, indent=2), encoding="utf-8")
    return env


async def fetch_api_counters(s) -> dict:
    text = (await s.api.http.get("/metrics")).text
    counters: dict[str, float] = {}
    for line in text.splitlines():
        if line.startswith("harness_events_total{"):
            outcome = line.split('outcome="')[1].split('"')[0]
            counters[outcome] = counters.get(outcome, 0) + float(line.rsplit(" ", 1)[1])
    return counters


async def main():
    started = time.time()
    RESULTS.mkdir(parents=True, exist_ok=True)
    env = write_environment()
    rows = []
    async with stack() as s:
        for name, spec in SPECS.items():
            batch = await asyncio.gather(*[one_run(s, name, i, spec) for i in range(N)])
            rows.extend(batch)
            print(f"{name}: ok {sum(1 for r in batch if r['ok'])}/{N}", flush=True)
        api_counters = await fetch_api_counters(s)
    df = save_rows("part2_events_runs", rows)
    summary, total, lat = summarize(df), totals(df, api_counters), latency_table(df)
    md = (f"# Part 2: events, deadlines, duplicates (simulator, N={N} per scenario)\n\n"
          f"Python {env['python']}, temporalio {env['packages']['temporalio']}, "
          f"total time {time.time() - started:.0f} s.\n\n"
          f"## Scenarios\n\n{to_markdown(summary)}\n\n"
          f"## Event and transition counters\n\n{to_markdown(total)}\n\n"
          f"## Latency between event receipt and state transition (seconds)\n\n"
          f"{to_markdown(lat)}\n")
    save_markdown("part2_events_summary", md)
    print(summary.to_string(index=False))
    print(total.to_string(index=False))
    print(lat.to_string(index=False))


if __name__ == "__main__":
    asyncio.run(main())