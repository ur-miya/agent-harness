import sys
from pathlib import Path

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from experiments import part3_analysis as analysis                       # noqa: E402
from experiments.part3_workload import WorkloadSpec, make_arrivals, parse_arm  # noqa: E402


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


def test_with_deadlines_changes_only_the_deadlines():
    spec = WorkloadSpec()
    strict = spec.with_deadlines(0.5)
    assert strict.classes["short"].deadline_s == 30 and strict.classes["long"].deadline_s == 150
    assert strict.classes["short"].latency_s == spec.classes["short"].latency_s
    assert strict.capacity_jobs_per_s == spec.capacity_jobs_per_s


def test_arm_names():
    assert parse_arm("fifo") == ("fifo", None)
    assert parse_arm("fair+cap8") == ("fair", 8)
    for bad in ("lifo", "fair+cap", "fair+capx"):
        with pytest.raises(ValueError):
            parse_arm(bad)


def test_window_shares_use_only_the_window():
    samples = pd.DataFrame({"t": range(101),
                            "cost:a": [30.0 * t if t < 50 else 1500.0 + 3.0 * (t - 50) for t in range(101)],
                            "cost:b": [1.0 * t for t in range(101)]})
    early = analysis.window_shares(samples, ["a", "b"], 10, 40)     # a: 30/s, b: 1/s
    late = analysis.window_shares(samples, ["a", "b"], 60, 90)      # a: 3/s,  b: 1/s
    assert abs(early["a"] - 30 / 31) < 1e-9
    assert abs(late["a"] - 0.75) < 1e-9


def test_shares_report_lists_every_configuration():
    rows = []
    for config, shares in (("fifo", (0.55, 0.27, 0.18)), ("fair-weighted", (0.14, 0.29, 0.57))):
        for tenant, share in zip(("noisy", "quiet-b", "quiet-c"), shares):
            rows.append({"config": config, "policy": "fair", "tenant": tenant, "weight": 1.0,
                         "concurrency": 10, "expected_share": 0.3, "granted_share": share,
                         "completed_share": share, "completed_jobs": 7})
    text = analysis.shares_report(rows, {"window_s": 150})
    assert "fifo" in text and "fair-weighted" in text and "Largest deviation" in text