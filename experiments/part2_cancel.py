import asyncio
import json
import time

import pandas as pd

from experiments.lib import publisher_counts, wait_for
from experiments.lib2 import (history_stats, is_status, latency_summary, save_markdown,
                              save_rows, stack, to_markdown, unique_key, wait_for_view)
from experiments.part1_kill import in_flight, succeeded

N = 10
TENANT = "exp-cancel"
SIM = {"seed": 42, "latency_s": 0.05}
TERMINAL = is_status("SUCCEEDED", "FAILED", "CANCELLED", "TIMED_OUT")


async def new_job(s, tag, params):
    return await s.api.create(TENANT, unique_key(tag), 600, params)


async def cancel_and_time(s, job):
    reply = await s.api.cancel(job)
    view = await wait_for_view(s.api, job, TERMINAL, timeout=60, poll=0.05)
    return reply, view, time.time() - reply.t_sent


async def cancel_queued(s):
    job = await new_job(s, "c1", {"hold_in_queue": True, "sim": SIM})
    await wait_for_view(s.api, job, is_status("QUEUED"))
    return job, *await cancel_and_time(s, job)


async def cancel_waiting(s):
    job = await new_job(s, "c2", {"approval_mode": "always", "sim": SIM})
    await wait_for_view(s.api, job, lambda v: v.get("status") == "WAITING_EVENT")
    return job, *await cancel_and_time(s, job)


async def cancel_between_steps(s):
    sim = {**SIM, "inter_step_delay_s": 6.0}
    job = await new_job(s, "c3", {"sim": sim})
    await asyncio.to_thread(wait_for, job, succeeded("fetch_documents"))
    return job, *await cancel_and_time(s, job)


async def cancel_during_llm_step(s):
    sim = {**SIM, "latency_s": 3.0}
    job = await new_job(s, "c4", {"sim": sim})
    await asyncio.to_thread(wait_for, job, in_flight("generate_draft"))
    await asyncio.sleep(0.5)
    return job, *await cancel_and_time(s, job)


async def cancel_during_publish(s):
    sim = {**SIM, "publish_fail_first_attempts": 2}
    job = await new_job(s, "c5", {"sim": sim})
    await asyncio.to_thread(
        wait_for, job, lambda rows: any(r["step"] == "publish_report" for r in rows))
    return job, *await cancel_and_time(s, job)


THREE = {"fetch_documents": 1, "extract_info": 1, "generate_draft": 1}
CASES = {
    "cancel_queued": dict(fn=cancel_queued, state="CANCELLED", detail="while queued",
                          acts={}, pubs=0, late=0, effect="cancelled"),
    "cancel_waiting": dict(fn=cancel_waiting, state="CANCELLED",
                           detail="while waiting for approval", acts=THREE, pubs=0, late=0,
                           effect="cancelled"),
    "cancel_between_steps": dict(fn=cancel_between_steps, state="CANCELLED",
                                 detail="before extract_info", acts={"fetch_documents": 1},
                                 pubs=0, late=(0, 1), effect="cancelled"),
    "cancel_during_llm_step": dict(fn=cancel_during_llm_step, state="CANCELLED",
                                   detail="before publish_report", acts=THREE, pubs=0,
                                   late=1, effect="cancelled"),
    "cancel_during_publish": dict(fn=cancel_during_publish, state="SUCCEEDED", detail=None,
                                  acts={**THREE, "publish_report": 1}, pubs=1, late=0,
                                  effect="ignored_publication_completed"),
}


async def finalize(s, name, run, spec, job, reply, view, time_to_stop):
    stats = await history_stats(s.client, job)
    pubs, _ = await asyncio.to_thread(publisher_counts, job)
    cancel_lat = next((e["latency_s"] for e in view.get("event_latencies", [])
                       if e["event"] == "cancel"), None)
    detail = view.get("detail", "")
    ok = (reply.status == 200 and reply.outcome == "applied"
          and view["status"] == spec["state"]
          and (spec["detail"] is None or detail.startswith(spec["detail"]))
          and stats["activity_scheduled"] == spec["acts"] and pubs == spec["pubs"]
          and view.get("late_results_discarded") in (
              spec["late"] if isinstance(spec["late"], tuple) else (spec["late"],))
          and view.get("cancel_effect") == spec["effect"]
          and stats["workflow_task_failed"] == 0 and stats["terminal_events"] == 1)
    return {
        "case": name, "run": run, "job_id": job, "state": view["status"], "detail": detail,
        "cancel_reply": f"{reply.status}:{reply.outcome}", "cancel_effect": view.get("cancel_effect"),
        "time_to_stop_s": round(time_to_stop, 3), "cancel_latency_wf_s": cancel_lat,
        "late_results_discarded": view.get("late_results_discarded"),
        "logical_publications": pubs, "workflow_task_failed": stats["workflow_task_failed"],
        "terminal_events": stats["terminal_events"],
        "activities_scheduled": json.dumps(stats["activity_scheduled"], sort_keys=True),
        "ok": ok, "error": "",
    }


async def one_run(s, name, run, spec):
    try:
        job, reply, view, tts = await spec["fn"](s)
        return await finalize(s, name, run, spec, job, reply, view, tts)
    except Exception as e:
        return {"case": name, "run": run, "ok": False, "error": f"{type(e).__name__}: {e}"}


def summarize(df: pd.DataFrame) -> pd.DataFrame:
    out = []
    for name, d in df.groupby("case", sort=False):
        stop = latency_summary(d["time_to_stop_s"].dropna().tolist())
        wf = latency_summary(d["cancel_latency_wf_s"].dropna().tolist())
        out.append({
            "case": name, "n": len(d), "ok": f"{int(d['ok'].sum())}/{len(d)}",
            "state": ", ".join(f"{k} x{v}" for k, v in d["state"].value_counts().items()),
            "effect": ", ".join(sorted({str(x) for x in d["cancel_effect"].dropna()})) or "-",
            "stop p50 (s)": stop["p50"], "stop p95 (s)": stop["p95"], "stop max (s)": stop["max"],
            "wf cancel latency p50 / p95 (s)": f"{wf['p50']} / {wf['p95']}" if wf["n"] else "-",
            "late results (0 / 1)": " / ".join(
                str(int((d["late_results_discarded"].fillna(0) == v).sum())) for v in (0, 1)),
        })
    return pd.DataFrame(out)


async def main():
    started = time.time()
    rows = []
    async with stack() as s:
        for name, spec in CASES.items():
            batch = await asyncio.gather(*[one_run(s, name, i, spec) for i in range(N)])
            rows.extend(batch)
            print(f"{name}: ok {sum(1 for r in batch if r['ok'])}/{N}", flush=True)
    df = save_rows("part2_cancel_runs", rows)
    summary = summarize(df)
    md = (f"# Part 2: cancellation boundaries (simulator, N={N} per case)\n\n"
          f"Total time {time.time() - started:.0f} s. Time to stop = from sending the cancel "
          f"request to observing the terminal state (polling every 0.05 s).\n\n"
          f"{to_markdown(summary)}\n")
    save_markdown("part2_cancel_summary", md)
    print(summary.to_string(index=False))


if __name__ == "__main__":
    asyncio.run(main())