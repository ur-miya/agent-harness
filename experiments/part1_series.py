import argparse
import asyncio
import json
import platform
import sys
from importlib import metadata

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd
from temporalio.client import Client

from experiments.lib import RESULTS, assert_port_free, make_publisher, make_worker
from experiments.part1_ack_retries import run_one
from experiments.part1_kill import HEARTBEAT_TIMEOUT_S, in_flight, run_control, run_kill, succeeded
from harness import metrics_store
from harness.config import TEMPORAL_ADDRESS

SEEDS = [101, 202, 303]
JITTER = 0.3

def ack_scenarios(seed: int):
    base = {"latency_s": 0.2, "latency_jitter_s": 0.1, "seed": seed}
    return [
        ("lost_ack_1", {**base, "lost_ack_first_attempts": 1}),
        ("lost_ack_2", {**base, "lost_ack_first_attempts": 2}),
        ("lost_ack_4", {**base, "lost_ack_first_attempts": 4}),
        ("lost_ack_5", {**base, "lost_ack_first_attempts": 5}),
        ("transient_recovers", {**base, "fail_first_attempts": 3}),
        ("retries_exhausted", {**base, "fail_first_attempts": 4}),
        ("permanent_error", {**base, "permanent_error_steps": ["extract_info"]}),
        ("publish_outage", {**base, "publish_fail_first_attempts": 5}),
        ("reconcile_unavailable", {**base, "lost_ack_first_attempts": 5, "reconcile_fail_first_attempts": 3}),
    ]

def pm(s) -> str:
    s = pd.to_numeric(s, errors="coerce").dropna()
    if s.empty:
        return "-"
    sd = s.std(ddof=1) if len(s) > 1 else 0.0
    return f"{s.mean():.2f} ± {sd:.2f}"

def summarize(df: pd.DataFrame) -> pd.DataFrame:
    out = []
    for sc, d in df.groupby("scenario", sort=False):
        out.append({
            "scenario": sc, "n": len(d),
            "state": ", ".join(f"{k} x{v}" for k, v in d["state"].value_counts().items()),
            "duration_s": pm(d["duration_s"]),
            "recovery_s": pm(d["recovery_s"]),
            "attempts": pm(d["attempts_total"]),
            "repeated_llm": pm(d["repeated_llm_calls"]),
            "repeated_tool": pm(d["repeated_tool_calls"]),
            "repeated_publish": pm(d["repeated_publish_calls"]),
            "requests": pm(d["publisher_requests"]),
            "logical_pubs": pm(d["logical_publications"]),
            "duplicates_max": int(d["duplicate_logical_publications"].max()),
            "reconciled": int(d["reconciled"].fillna(False).astype(bool).sum()),
            "extra_tokens_est": pm(d["extra_tokens_est"]),
            "reasons": ", ".join(sorted({str(x) for x in d["reason"].fillna("") if x})) or "-",
        })
    return pd.DataFrame(out)

def to_markdown(df: pd.DataFrame) -> str:
    head = "| " + " | ".join(df.columns) + " |"
    sep = "|" + "|".join("---" for _ in df.columns) + "|"
    body = ["| " + " | ".join(str(v) for v in r) + " |" for r in df.itertuples(index=False)]
    return "\n".join([head, sep, *body])

def charts(df: pd.DataFrame) -> None:
    g = df.groupby("scenario", sort=False)
    dur = g["duration_s"].agg(["mean", "std"]).fillna(0)
    rec = g["recovery_s"].agg(["mean", "std"]).fillna(0)
    n = int(g.size().min())
    order = ["gap_control", "kill_between_steps", "llm_control",
             "kill_llm_short_downtime", "kill_llm_long_downtime"]
    kills = ["kill_between_steps", "kill_llm_short_downtime", "kill_llm_long_downtime"]
    fig, ax = plt.subplots(1, 2, figsize=(12, 4.8))
    d = dur.loc[order]
    ax[0].bar(range(len(d)), d["mean"], yerr=d["std"], capsize=4)
    ax[0].set_xticks(range(len(d)))
    ax[0].set_xticklabels(order, rotation=25, ha="right")
    ax[0].set_ylabel("job duration, s")
    ax[0].set_title(f"Job duration with and without worker kill (n={n} per bar)")
    r = rec.loc[kills]
    ax[1].bar(range(len(r)), r["mean"], yerr=r["std"], capsize=4)
    ax[1].set_xticks(range(len(r)))
    ax[1].set_xticklabels(kills, rotation=25, ha="right")
    ax[1].set_ylabel("worker ready -> resumed processing, s")
    ax[1].set_title(f"Recovery time (n={n} per bar)")
    fig.tight_layout()
    fig.savefig(RESULTS / "part1_recovery.png", dpi=150)

def environment(seeds, repeats) -> dict:
    versions = {}
    for pkg in ["temporalio", "fastapi", "uvicorn", "httpx", "psycopg", "prometheus-client", "pandas"]:
        try:
            versions[pkg] = metadata.version(pkg)
        except metadata.PackageNotFoundError:
            versions[pkg] = "n/a"
    return {"python": sys.version, "platform": platform.platform(),
            "machine": platform.machine(), "processor": platform.processor(),
            "packages": versions, "seeds": seeds, "repeats": repeats,
            "latency_jitter_s_kill_scenarios": JITTER,
            "heartbeat_timeout_s": HEARTBEAT_TIMEOUT_S}

async def main(repeats: int) -> None:
    for port in (8001, 9100):
        assert_port_free(port)
    metrics_store.ensure_schema()
    RESULTS.mkdir(parents=True, exist_ok=True)
    raw_path = RESULTS / "part1_runs.csv"
    rows: list[dict] = []

    def record(m: dict, seed: int, rep: int) -> None:
        m.update(seed=seed, repeat=rep)
        rows.append(m)
        pd.DataFrame(rows).to_csv(raw_path, index=False)
        print(f"[{len(rows):3d}] seed={seed} rep={rep} {m['scenario']:<26} "
              f"{m['state']:<10} {m['duration_s']:>7.2f}s", flush=True)

    pub = make_publisher()
    try:
        pub.start()
        client = await Client.connect(TEMPORAL_ADDRESS)
        for rep in range(1, repeats + 1):
            for seed in SEEDS:
                gap = {"latency_s": 1.0, "latency_jitter_s": JITTER,
                       "inter_step_delay_s": 6.0, "seed": seed}
                llm = {"latency_s": 4.0, "latency_jitter_s": JITTER, "seed": seed}
                record(await run_control(client, "gap_control", gap), seed, rep)
                record(await run_kill(client, "kill_between_steps", gap,
                                      succeeded("extract_info"), 1.0, 8.0), seed, rep)
                record(await run_control(client, "llm_control", llm), seed, rep)
                record(await run_kill(client, "kill_llm_short_downtime", llm,
                                      in_flight("generate_draft"), 1.5, 2.0), seed, rep)
                record(await run_kill(client, "kill_llm_long_downtime", llm,
                                      in_flight("generate_draft"), 1.5,
                                      HEARTBEAT_TIMEOUT_S + 5.0), seed, rep)
                worker = make_worker()
                try:
                    worker.start()
                    for name, sim in ack_scenarios(seed):
                        record(await run_one(client, name, sim), seed, rep)
                finally:
                    worker.kill()
    finally:
        pub.kill()

    df = pd.DataFrame(rows)
    df["recovery_s"] = pd.to_numeric(df["recovery_s"], errors="coerce")
    summary = summarize(df)
    summary.to_csv(RESULTS / "part1_summary.csv", index=False)
    (RESULTS / "part1_summary.md").write_text(to_markdown(summary), encoding="utf-8")
    (RESULTS / "environment.json").write_text(
        json.dumps(environment(SEEDS, repeats), indent=2), encoding="utf-8")
    charts(df)
    print(to_markdown(summary))

if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--repeats", type=int, default=1)
    asyncio.run(main(ap.parse_args().repeats))