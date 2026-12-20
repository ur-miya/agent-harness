import sys
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from experiments import part3_analysis as analysis                       # noqa: E402
from experiments.part3_workload import WorkloadSpec, make_arrivals       # noqa: E402


def test_arrivals_are_a_pure_function_of_the_seed():
    spec = WorkloadSpec()
    assert make_arrivals(spec, 101) == make_arrivals(spec, 101)
    assert make_arrivals(spec, 101) != make_arrivals(spec, 102)


def test_the_burst_exceeds_capacity_and_one_tenant_dominates():
    spec = WorkloadSpec()
    arrivals = make_arrivals(spec, 101)
    by_phase = {p.name: sum(1 for a in arrivals if a.phase == p.name) / p.duration_s
                for p in spec.phases}
    assert by_phase["burst"] > spec.capacity_jobs_per_s > by_phase["steady"]
    assert by_phase["recovery"] < spec.capacity_jobs_per_s
    noisy = sum(1 for a in arrivals if a.tenant == "noisy")
    assert noisy > 0.5 * len(arrivals)
    assert {a.cls for a in arrivals} == {"short", "long"}
    assert all(a.at_s == sorted(x.at_s for x in arrivals)[i] for i, a in enumerate(arrivals))


def test_scaling_keeps_the_relative_load():
    spec, small = WorkloadSpec(), WorkloadSpec().scaled(0.1)
    # the publish estimate (0.1 s) is not scaled, hence the tolerance
    assert abs(small.capacity_jobs_per_s * 0.1 / spec.capacity_jobs_per_s - 1) < 0.1
    ratio = len(make_arrivals(small, 7)) / len(make_arrivals(spec, 7))
    assert 0.8 < ratio < 1.25


def test_measured_overhead_lowers_the_capacity_and_is_not_scaled():
    spec = WorkloadSpec()
    loaded = WorkloadSpec(overhead_s=0.5)
    assert loaded.capacity_jobs_per_s < spec.capacity_jobs_per_s
    assert loaded.scaled(0.25).overhead_s == 0.5


def _frame():
    rows = []
    for arm in ("fifo", "fair"):
        for i in range(8):
            ok = i < 6
            rows.append({"arm": arm, "seed": 1, "idx": i, "tenant": "a" if i % 2 else "b",
                         "cls": "short", "phase": "burst", "accepted": i < 7,
                         "reject_reason": "" if i < 7 else "queue_full",
                         "state": "SUCCEEDED" if ok else ("TIMED_OUT" if i == 6 else "REJECTED"),
                         "slot_wait_s": float(i) if i < 7 else None,
                         "first_wait_s": float(i) / 2 if i < 7 else None,
                         "finished_s": 70.0 + i})
    return pd.DataFrame(rows)


def test_analysis_counts_observations_and_shares():
    spec = WorkloadSpec()
    jobs = _frame()
    samples = pd.DataFrame([{"arm": arm, "seed": 1, "t": float(t), "queued": t, "active": 4,
                             "oldest_age_s": 1.0, "generation": 0,
                             **{f"cost:{n}": float(t) * (1 + k) for k, n in enumerate(spec.tenants)}}
                            for arm in ("fifo", "fair") for t in range(0, 130)])
    waits = analysis.waits_table(jobs)
    assert waits["n"].sum() == 12                                  # 6 successful jobs per arm
    assert set(waits["n incl. expired"]) <= {3, 4}
    losses = analysis.losses_table(jobs)
    assert losses["rejected"].sum() == 2 and losses["timed_out"].sum() == 2
    share = analysis.share_table(jobs, samples, spec)
    for _, g in share.groupby("arm"):
        assert abs(sum(float(v.rstrip("%")) for v in g["granted work share in burst"]) - 100) < 0.5
    text = analysis.report(jobs, samples, spec, {"seeds": "1"})
    assert "FIFO vs FAIR" in text and "| arm |" in text