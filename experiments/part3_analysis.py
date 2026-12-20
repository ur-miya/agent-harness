import numpy as np
import pandas as pd

from experiments.part3_workload import WorkloadSpec


def _md(df: pd.DataFrame) -> str:
    head = "| " + " | ".join(str(c) for c in df.columns) + " |"
    sep = "|" + "|".join("---" for _ in df.columns) + "|"
    body = ["| " + " | ".join(str(v) for v in row) + " |" for row in df.itertuples(index=False)]
    return "\n".join([head, sep, *body])


def _pm(values) -> str:
    s = pd.to_numeric(pd.Series(list(values)), errors="coerce").dropna()
    if s.empty:
        return "-"
    return f"{s.mean():.2f} ± {(s.std(ddof=1) if len(s) > 1 else 0.0):.2f}"


def _q(values, q: float) -> float:
    return float(np.percentile(values, q)) if len(values) else float("nan")


def phase_windows(spec: WorkloadSpec) -> dict[str, tuple[float, float]]:
    out, start = {}, 0.0
    for p in spec.phases:
        out[p.name] = (start, start + p.duration_s)
        start += p.duration_s
    return out


def overview(jobs: pd.DataFrame, spec: WorkloadSpec) -> pd.DataFrame:
    windows = phase_windows(spec)
    rows = []
    for (arm, seed), g in jobs.groupby(["arm", "seed"], sort=False):
        done = g[g["state"] == "SUCCEEDED"]
        row = {"arm": arm, "seed": seed, "submitted": len(g), "accepted": int(g["accepted"].sum()),
               "rejected": int((~g["accepted"]).sum()), "succeeded": len(done),
               "timed_out": int((g["state"] == "TIMED_OUT").sum()),
               "other": int(g["accepted"].sum() - len(done) - (g["state"] == "TIMED_OUT").sum())}
        for name, (a, b) in windows.items():
            row[f"jobs_per_s_{name}"] = ((done["finished_s"] >= a) & (done["finished_s"] < b)).sum() / (b - a)
        rows.append(row)
    return pd.DataFrame(rows)


def overview_table(ov: pd.DataFrame) -> pd.DataFrame:
    cols = [c for c in ov.columns if c.startswith("jobs_per_s_")]
    rows = []
    for arm, g in ov.groupby("arm", sort=False):
        row = {"arm": arm, "runs": len(g)}
        for c in ("submitted", "accepted", "rejected", "succeeded", "timed_out", "other"):
            row[c] = _pm(g[c])
        for c in cols:
            row["done/s " + c.replace("jobs_per_s_", "")] = _pm(g[c])
        rows.append(row)
    return pd.DataFrame(rows)


def waits_table(jobs: pd.DataFrame) -> pd.DataFrame:
    done = jobs[jobs["state"] == "SUCCEEDED"]
    per_run = (done.groupby(["arm", "tenant", "cls", "seed"])["slot_wait_s"]
               .apply(lambda s: _q(s, 95)).reset_index(name="p95"))
    rows = []
    for (arm, tenant, cls), g in done.groupby(["arm", "tenant", "cls"], sort=False):
        runs = per_run[(per_run.arm == arm) & (per_run.tenant == tenant) & (per_run.cls == cls)]
        both = jobs[(jobs["arm"] == arm) & (jobs["tenant"] == tenant) & (jobs["cls"] == cls)
                    & jobs["state"].isin(["SUCCEEDED", "TIMED_OUT"])]
        rows.append({"arm": arm, "tenant": tenant, "class": cls, "n": len(g),
                     "wait p50, s": round(_q(g["slot_wait_s"], 50), 2),
                     "wait p95, s": round(_q(g["slot_wait_s"], 95), 2),
                     "wait max, s": round(float(g["slot_wait_s"].max()), 2),
                     "p95 per run, s": _pm(runs["p95"]),
                     "first-step wait p95, s": round(_q(g["first_wait_s"].dropna(), 95), 2),
                     "n incl. expired": len(both),
                     "p95 incl. expired, s": round(_q(both["slot_wait_s"].dropna(), 95), 2)})
    out = pd.DataFrame(rows)
    return out.sort_values(["tenant", "class", "arm"]).reset_index(drop=True)


def losses_table(jobs: pd.DataFrame) -> pd.DataFrame:
    rows = []
    for (arm, tenant), g in jobs.groupby(["arm", "tenant"], sort=False):
        rows.append({"arm": arm, "tenant": tenant, "submitted": len(g),
                     "rejected": int((~g["accepted"]).sum()),
                     "queue_full": int((g["reject_reason"] == "queue_full").sum()),
                     "tenant_queue_full": int((g["reject_reason"] == "tenant_queue_full").sum()),
                     "timed_out": int((g["state"] == "TIMED_OUT").sum()),
                     "succeeded": int((g["state"] == "SUCCEEDED").sum())})
    return pd.DataFrame(rows).sort_values(["tenant", "arm"]).reset_index(drop=True)


def _cost_at(samples: pd.DataFrame, tenant: str, t: float) -> float:
    col = f"cost:{tenant}"
    before = samples[samples["t"] <= t]
    return float(before[col].iloc[-1]) if len(before) else 0.0


def share_table(jobs: pd.DataFrame, samples: pd.DataFrame, spec: WorkloadSpec,
                window: str = "burst") -> pd.DataFrame:
    a, b = phase_windows(spec)[window]
    tenants = list(spec.tenants)
    rows = []
    for (arm, seed), s in samples.groupby(["arm", "seed"], sort=False):
        granted = {t: _cost_at(s, t, b) - _cost_at(s, t, a) for t in tenants}
        j = jobs[(jobs["arm"] == arm) & (jobs["seed"] == seed) & (jobs["phase"] == window)]
        demand = {t: float(sum(spec.classes[c].work_s for c in j[j["tenant"] == t]["cls"]))
                  for t in tenants}
        for t in tenants:
            rows.append({"arm": arm, "seed": seed, "tenant": t,
                         "granted": granted[t] / max(sum(granted.values()), 1e-9),
                         "demand": demand[t] / max(sum(demand.values()), 1e-9)})
    df = pd.DataFrame(rows)
    out = []
    for (arm, tenant), g in df.groupby(["arm", "tenant"], sort=False):
        out.append({"arm": arm, "tenant": tenant,
                    f"demand share in {window}": f"{100 * g['demand'].mean():.1f}%",
                    f"granted work share in {window}": f"{100 * g['granted'].mean():.1f}%",
                    "equal-weight share": f"{100 / len(tenants):.1f}%"})
    return pd.DataFrame(out).sort_values(["tenant", "arm"]).reset_index(drop=True)


def queue_table(samples: pd.DataFrame, spec: WorkloadSpec) -> pd.DataFrame:
    rows = []
    for name, (a, b) in phase_windows(spec).items():
        for (arm, seed), s in samples.groupby(["arm", "seed"], sort=False):
            w = s[(s["t"] >= a) & (s["t"] < b)]
            rows.append({"arm": arm, "seed": seed, "phase": name, "max_queue": w["queued"].max(),
                         "mean_queue": w["queued"].mean(), "max_active": w["active"].max(),
                         "oldest_age": w["oldest_age_s"].max()})
    df = pd.DataFrame(rows)
    out = []
    for (arm, phase), g in df.groupby(["arm", "phase"], sort=False):
        out.append({"arm": arm, "phase": phase, "max queue": _pm(g["max_queue"]),
                    "mean queue": _pm(g["mean_queue"]), "max active": int(g["max_active"].max()),
                    "oldest queued age max, s": round(float(g["oldest_age"].max()), 1)})
    order = {n: i for i, n in enumerate(phase_windows(spec))}
    res = pd.DataFrame(out)
    return res.sort_values(["phase", "arm"], key=lambda c: c.map(order) if c.name == "phase" else c
                           ).reset_index(drop=True)


def losses_by_class_table(jobs: pd.DataFrame) -> pd.DataFrame:
    rows = []
    for (arm, tenant, cls), g in jobs.groupby(["arm", "tenant", "cls"], sort=False):
        accepted = int(g["accepted"].sum())
        expired = int((g["state"] == "TIMED_OUT").sum())
        rows.append({"arm": arm, "tenant": tenant, "class": cls, "submitted": len(g),
                     "rejected": len(g) - accepted, "expired": expired,
                     "expired % of accepted": round(100 * expired / accepted, 1) if accepted else 0.0,
                     "succeeded": int((g["state"] == "SUCCEEDED").sum())})
    return pd.DataFrame(rows).sort_values(["tenant", "class", "arm"]).reset_index(drop=True)


def window_shares(samples: pd.DataFrame, tenants: list[str], start: float, end: float) -> dict:
    """Share of granted (estimated) work per tenant between two moments of one run."""
    granted = {t: _cost_at(samples, t, end) - _cost_at(samples, t, start) for t in tenants}
    total = sum(granted.values()) or 1e-9
    return {t: v / total for t, v in granted.items()}


def shares_report(rows: list[dict], meta: dict) -> str:
    df = pd.DataFrame(rows)
    table = pd.DataFrame({
        "config": df["config"], "tenant": df["tenant"], "weight": df["weight"],
        "jobs in system": df["concurrency"],
        "expected share": (100 * df["expected_share"]).round(1).astype(str) + "%",
        "granted work share": (100 * df["granted_share"]).round(1).astype(str) + "%",
        "completed work share": (100 * df["completed_share"]).round(1).astype(str) + "%",
        "completed jobs": df["completed_jobs"]})
    errors = (df.assign(err=(df["granted_share"] - df["expected_share"]).abs())
              .groupby("config", sort=False)["err"].max())
    err = pd.DataFrame({"config": errors.index, "max |granted - expected|, points":
                        (100 * errors.values).round(1)})
    return "\n".join([
        "# Part 3: work shares under saturation (closed loop)\n",
        "```\n" + "\n".join(f"{k}: {v}" for k, v in meta.items()) + "\n```\n",
        "Every tenant always has jobs waiting, so the scheduler alone decides who runs. Expected "
        "share: proportional to the number of jobs in the system for FIFO, proportional to the "
        "weight for FAIR. Shares are measured over the window after the first quarter of the run.\n",
        _md(table) + "\n", "## Largest deviation per configuration\n", _md(err) + "\n"])


def dispatcher_table(samples: pd.DataFrame) -> pd.DataFrame:
    g = samples.groupby(["arm", "seed"], sort=False)["generation"].max().reset_index()
    return g.rename(columns={"generation": "continue-as-new count"})


def charts(jobs: pd.DataFrame, samples: pd.DataFrame, spec: WorkloadSpec, out_dir,
           prefix: str = "part3") -> list[str]:
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        return []
    paths = []
    seed = sorted(samples["seed"].unique())[0]
    fig, axes = plt.subplots(3, 1, figsize=(9, 8), sharex=True)
    for arm, g in samples[samples["seed"] == seed].groupby("arm", sort=False):
        axes[0].plot(g["t"], g["queued"], label=arm)
        axes[1].plot(g["t"], g["active"], label=arm)
        axes[2].plot(g["t"], g["oldest_age_s"], label=arm)
    for ax, title in zip(axes, ("queued step requests", "active steps", "age of oldest queued, s")):
        ax.set_ylabel(title)
        for name, (a, b) in phase_windows(spec).items():
            if name == "burst":
                ax.axvspan(a, b, color="orange", alpha=0.15)
        ax.legend()
    axes[-1].set_xlabel(f"time since start, s (seed {seed}; shaded = burst)")
    fig.tight_layout()
    p = out_dir / f"{prefix}_queue_over_time.png"
    fig.savefig(p, dpi=130)
    plt.close(fig)
    paths.append(str(p))

    table = waits_table(jobs)
    labels = [f"{t}\n{c}" for t, c in table[["tenant", "class"]].drop_duplicates().itertuples(index=False)]
    fig, ax = plt.subplots(figsize=(9, 4.5))
    arms = list(table["arm"].unique())
    width = 0.8 / len(arms)
    for i, arm in enumerate(arms):
        vals = [table[(table.arm == arm) & (table.tenant == l.split("\n")[0])
                      & (table["class"] == l.split("\n")[1])]["wait p95, s"].sum()
                for l in labels]
        ax.bar(np.arange(len(labels)) + i * width, vals, width, label=arm)
    ax.set_xticks(np.arange(len(labels)) + width * (len(arms) - 1) / 2, labels)
    ax.set_ylabel("p95 total slot wait, s")
    ax.legend()
    fig.tight_layout()
    p = out_dir / f"{prefix}_wait_p95.png"
    fig.savefig(p, dpi=130)
    plt.close(fig)
    paths.append(str(p))
    return paths


def report(jobs: pd.DataFrame, samples: pd.DataFrame, spec: WorkloadSpec, meta: dict) -> str:
    ov = overview(jobs, spec)
    parts = [
        "# Part 3: FIFO vs FAIR under overload (simulator)\n",
        "```\n" + "\n".join(f"{k}: {v}" for k, v in meta.items()) + "\n```\n",
        f"Estimated capacity: {spec.capacity_jobs_per_s:.2f} jobs/s at {spec.max_active} slots "
        f"(mean work {spec.mean_work_s:.1f} slot-seconds per job, including a measured overhead of "
        f"{spec.overhead_s:.2f} s per step). Phases: "
        + ", ".join(f"{p.name} {p.duration_s:g} s at {p.load:g}x capacity" for p in spec.phases)
        + ". Deadlines: " + ", ".join(f"{c.name} {c.deadline_s} s" for c in spec.classes.values())
        + ".\n",
        "## Outcomes and throughput (mean ± sd over runs)\n", _md(overview_table(ov)) + "\n",
        "## Waiting time for a slot by tenant and class (successful jobs, all runs pooled)\n",
        _md(waits_table(jobs)) + "\n",
        "## Rejections and expired deadlines (sum over runs)\n", _md(losses_table(jobs)) + "\n",
        "## Expired deadlines by tenant and class (sum over runs)\n",
        _md(losses_by_class_table(jobs)) + "\n",
        "## Share of processed work during the burst\n", _md(share_table(jobs, samples, spec)) + "\n",
        "## Queue and active steps by phase\n", _md(queue_table(samples, spec)) + "\n",
        "## Dispatcher restarts (continue-as-new) per run\n", _md(dispatcher_table(samples)) + "\n",
    ]
    return "\n".join(parts)