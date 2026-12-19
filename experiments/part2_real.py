import argparse
import asyncio
import time

from experiments.lib import ROOT, publisher_counts, wait_for
from experiments.lib2 import (history_stats, is_status, is_waiting, save_markdown, save_rows,
                              stack, to_markdown, unique_key, wait_for_view)
from experiments.part1_real import OPTIONAL, REQUIRED, load_env, preflight, step_details

TENANT = "exp-real2"
TERMINAL = is_status("SUCCEEDED", "FAILED", "CANCELLED", "TIMED_OUT")
SCENARIOS = ("real_approve_on_time", "real_auto", "real_cancel_during_llm")


def fetched(rows) -> bool:
    return any(r["step"] == "fetch_documents" and r["outcome"] == "success" for r in rows)


async def run_one(s, scenario: str, run: int) -> dict:
    t0 = time.time()
    approval_mode = "auto" if scenario == "real_auto" else "always"
    job = await s.api.create(TENANT, unique_key("real"), 600,
                             {"mode": "real", "approval_mode": approval_mode})
    waited, ack_outcome, stop_s = False, "", None
    if scenario == "real_cancel_during_llm":
        await asyncio.to_thread(wait_for, job, fetched, 60.0)
        await asyncio.sleep(0.3)
        t_cancel = time.time()
        await s.api.cancel(job)
        final = await wait_for_view(s.api, job, TERMINAL, timeout=180)
        stop_s = round(time.time() - t_cancel, 3)
    else:
        view = await wait_for_view(s.api, job, lambda v: is_waiting(v) or TERMINAL(v),
                                   timeout=180)
        if is_waiting(view):
            waited = True
            ack = await s.api.approve(job, f"{job}:a", view["approval_id"])
            ack_outcome = ack.outcome
        final = await wait_for_view(s.api, job, TERMINAL, timeout=180)
    total_s = round(time.time() - t0, 3)
    stats = await history_stats(s.client, job)
    pubs, _ = await asyncio.to_thread(publisher_counts, job)
    d = await asyncio.to_thread(step_details, job)
    state = final["status"]
    tokens = int(d.get("generate_draft_completion_tok") or 0)
    if scenario == "real_cancel_during_llm":
        ok = state == "CANCELLED" and pubs == 0 and "publish_report" not in stats["activity_scheduled"]
    elif scenario == "real_approve_on_time":
        ok = state == "SUCCEEDED" and waited and ack_outcome == "applied" and pubs == 1
    else:
        ok = state == "SUCCEEDED" and pubs == 1 and (waited == (tokens >= 1024))
    ok = (ok and not d.get("any_simulated_llm", False) and stats["workflow_task_failed"] == 0
          and stats["terminal_events"] == 1)
    lat = final.get("event_latencies") or []
    return {"scenario": scenario, "run": run, "job_id": job, "state": state,
            "reason": final.get("reason", ""), "waited_for_approval": waited,
            "approve_ack": ack_outcome, "total_s": total_s, "stop_s": stop_s,
            "extract_info_s": d.get("extract_info_s"), "generate_draft_s": d.get("generate_draft_s"),
            "draft_completion_tok": tokens, "draft_finish": d.get("generate_draft_finish"),
            "publications": pubs, "late_results": final.get("late_results_discarded"),
            "cancel_effect": final.get("cancel_effect", ""),
            "event_latency_s": lat[-1]["latency_s"] if lat else None,
            "simulated": d.get("any_simulated_llm"), "ok": bool(ok), "error": ""}


async def main(n: int) -> None:
    started = time.time()
    env = load_env(ROOT / ".env")
    preflight(env)
    worker_env = {k: env[k] for k in REQUIRED + OPTIONAL if k in env}
    rows = []
    async with stack(worker_env=worker_env) as s:
        for scenario in SCENARIOS:
            for i in range(1, n + 1):
                try:
                    row = await run_one(s, scenario, i)
                except Exception as e:
                    row = {"scenario": scenario, "run": i, "ok": False,
                           "error": f"{type(e).__name__}: {e}"}
                rows.append(row)
                print(f"{scenario} run {i}: ok={row['ok']} state={row.get('state')}", flush=True)
    df = save_rows("part2_real_runs", rows)
    cols = ["scenario", "run", "state", "waited_for_approval", "total_s", "stop_s",
            "extract_info_s", "generate_draft_s", "draft_completion_tok", "draft_finish",
            "publications", "late_results", "event_latency_s", "ok"]
    table = df[[c for c in cols if c in df.columns]]
    md = (f"# Part 2: real LLM run (model {env['VLLM_MODEL']}, N={n} per scenario)\n\n"
          f"Total time {time.time() - started:.0f} s. Real-model results only; the simulator "
          f"results are reported separately.\n\n{to_markdown(table)}\n")
    save_markdown("part2_real_summary", md)
    print(table.to_string(index=False))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--n", type=int, default=3)
    args = parser.parse_args()
    asyncio.run(main(args.n))