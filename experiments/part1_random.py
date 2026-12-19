import asyncio
import hashlib
import math

import pandas as pd
import psycopg
from temporalio.client import Client

from experiments.lib import (RESULTS, assert_port_free, collect, make_publisher, make_worker,
                             start_job, wait_result)
from harness import metrics_store
from harness.config import TEMPORAL_ADDRESS
from harness.publisher import app as publisher

SEEDS = [101, 202, 303]
JOBS_PER_SEED = 20
BATCH = 10
RATE = 0.5
MAX_ATTEMPTS = [4, 4, 4, 5]  # fetch_documents, extract_info, generate_draft, publish_report

def theory(p: float) -> tuple[float, float]:
    """P(job succeeds) and expected activity attempts per job (incl. the reconcile lookup)."""
    reach, attempts = 1.0, 0.0
    for i, a in enumerate(MAX_ATTEMPTS):
        if i == len(MAX_ATTEMPTS) - 1:
            attempts += reach * p ** a            # publish exhausted -> one reconcile attempt
        attempts += reach * (1 - p ** a) / (1 - p)
        reach *= 1 - p ** a
    return reach, attempts

def wilson(k: int, n: int, z: float = 1.96) -> tuple[float, float]:
    p = k / n
    d = 1 + z * z / n
    c = p + z * z / (2 * n)
    m = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n))
    return (c - m) / d, (c + m) / d

def reset_job(job_id: str) -> None:
    with psycopg.connect(metrics_store.dsn()) as conn:
        conn.execute("DELETE FROM activity_attempts WHERE job_id = %s", (job_id,))
    with psycopg.connect(publisher.dsn()) as conn:
        conn.execute("DELETE FROM publication_requests WHERE job_id = %s", (job_id,))
        conn.execute("DELETE FROM publications WHERE job_id = %s", (job_id,))

async def run_job(client: Client, seed: int, k: int) -> dict:
    job_id = f"rand-{seed}-{k:02d}"
    await asyncio.to_thread(reset_job, job_id)
    sim = {"seed": seed, "latency_s": 0.05, "transient_error_rate": RATE}
    await start_job(client, job_id, sim)
    await wait_result(client, job_id)
    m = await collect(client, job_id)
    m.update(seed=seed, k=k, scenario="random_errors", rate=RATE)
    return m

def summarize(df: pd.DataFrame) -> pd.DataFrame:
    p_succ, att = theory(RATE)
    rows = []
    for label, d in [*[(str(s), g) for s, g in df.groupby("seed")], ("all", df)]:
        n, k = len(d), int((d["state"] == "SUCCEEDED").sum())
        lo, hi = wilson(k, n)
        rows.append({
            "seed": label, "n": n, "succeeded": k,
            "success_rate": f"{k / n:.3f}", "wilson95": f"[{lo:.3f}, {hi:.3f}]",
            "mean_attempts": f"{d['attempts_total'].mean():.2f}",
            "mean_duration_s": f"{d['duration_s'].mean():.2f}",
            "failure_reasons": ", ".join(f"{r} x{c}" for r, c in
                                         d.loc[d['state'] != 'SUCCEEDED', 'reason'].value_counts().items()) or "-",
        })
    rows.append({"seed": "theory", "n": "-", "succeeded": "-",
                 "success_rate": f"{p_succ:.3f}", "wilson95": "-",
                 "mean_attempts": f"{att:.2f}", "mean_duration_s": "-", "failure_reasons": "-"})
    return pd.DataFrame(rows)

def to_markdown(df: pd.DataFrame) -> str:
    head = "| " + " | ".join(df.columns) + " |"
    sep = "|" + "|".join("---" for _ in df.columns) + "|"
    body = ["| " + " | ".join(str(v) for v in r) + " |" for r in df.itertuples(index=False)]
    return "\n".join([head, sep, *body])

async def main() -> None:
    for port in (8001, 9100):
        assert_port_free(port)
    metrics_store.ensure_schema()
    pub, worker = make_publisher(), make_worker()
    rows: list[dict] = []
    try:
        pub.start()
        worker.start()
        client = await Client.connect(TEMPORAL_ADDRESS)
        for seed in SEEDS:
            ks = list(range(1, JOBS_PER_SEED + 1))
            for i in range(0, len(ks), BATCH):
                rows += await asyncio.gather(*[run_job(client, seed, k) for k in ks[i:i + BATCH]])
            print(f"seed {seed} done", flush=True)
    finally:
        worker.kill()
        pub.kill()
    df = pd.DataFrame(rows).sort_values(["seed", "k"])
    RESULTS.mkdir(parents=True, exist_ok=True)
    df.to_csv(RESULTS / "part1_random_runs.csv", index=False)
    summary = summarize(df)
    summary.to_csv(RESULTS / "part1_random_summary.csv", index=False)
    (RESULTS / "part1_random_summary.md").write_text(to_markdown(summary), encoding="utf-8")
    sig = hashlib.sha256("\n".join(
        f"{r.job_id},{r.state},{r.attempts_total}" for r in df.itertuples()).encode()).hexdigest()[:16]
    print(to_markdown(summary))
    print("reproducibility signature:", sig)

if __name__ == "__main__":
    asyncio.run(main())