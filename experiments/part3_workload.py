import random
from dataclasses import dataclass, field, replace

PUBLISH_COST_S = 0.1          # estimated slot time of publish_report (the publisher is not simulated)
STEPS_WITH_LATENCY = 3        # fetch_documents, extract_info, generate_draft use sim latency_s


@dataclass(frozen=True)
class JobClass:
    name: str
    latency_s: float          # simulated duration of each of the three simulated steps
    jitter_s: float           # deterministic extra latency in [0, jitter_s) per step
    deadline_s: int           # job deadline, counted from creation (queue time included)

    @property
    def work_s(self) -> float:
        return STEPS_WITH_LATENCY * (self.latency_s + self.jitter_s / 2) + PUBLISH_COST_S


@dataclass(frozen=True)
class Phase:
    name: str
    duration_s: float
    load: float               # arrival rate as a multiple of the processing capacity


@dataclass(frozen=True)
class WorkloadSpec:
    max_active: int = 16
    tenants: dict = field(default_factory=lambda: {"noisy": 0.60, "quiet-b": 0.25, "quiet-c": 0.15})
    mix: dict = field(default_factory=lambda: {"short": 0.70, "long": 0.30})
    classes: dict = field(default_factory=lambda: {
        "short": JobClass("short", 1.0, 0.2, 60),
        "long": JobClass("long", 10.0, 2.0, 300)})
    phases: tuple = (Phase("steady", 60, 0.5), Phase("burst", 40, 2.0), Phase("recovery", 120, 0.5))
    overhead_s: float = 0.0   # measured extra slot time per step (dispatch and activity hand-over)

    def scaled(self, k: float) -> "WorkloadSpec":
        """Same relative load with all times multiplied by k (for quick smoke runs)."""
        classes = {n: JobClass(n, c.latency_s * k, c.jitter_s * k, max(5, int(c.deadline_s * k)))
                   for n, c in self.classes.items()}
        phases = tuple(Phase(p.name, p.duration_s * k, p.load) for p in self.phases)
        return WorkloadSpec(self.max_active, self.tenants, self.mix, classes, phases,
                            self.overhead_s)         # overhead is a property of the system: not scaled

    def with_deadlines(self, factor: float) -> "WorkloadSpec":
        """Same workload with every class deadline multiplied by `factor`."""
        classes = {n: replace(c, deadline_s=max(5, int(c.deadline_s * factor)))
                   for n, c in self.classes.items()}
        return replace(self, classes=classes)

    @property
    def mean_work_s(self) -> float:
        steps = STEPS_WITH_LATENCY + 1
        return sum(share * (self.classes[name].work_s + steps * self.overhead_s)
                   for name, share in self.mix.items())

    @property
    def capacity_jobs_per_s(self) -> float:
        return self.max_active / self.mean_work_s


@dataclass(frozen=True)
class Arrival:
    idx: int
    at_s: float
    phase: str
    tenant: str
    cls: str


def make_arrivals(spec: WorkloadSpec, seed: int) -> list[Arrival]:
    rng = random.Random(seed)
    tenants, t_weights = list(spec.tenants), list(spec.tenants.values())
    classes, c_weights = list(spec.mix), list(spec.mix.values())
    out: list[Arrival] = []
    start = 0.0
    for phase in spec.phases:
        rate = phase.load * spec.capacity_jobs_per_s
        t = start
        while True:
            t += rng.expovariate(rate)               # Poisson arrivals
            if t >= start + phase.duration_s:
                break
            out.append(Arrival(len(out), round(t, 4), phase.name,
                               rng.choices(tenants, t_weights)[0],
                               rng.choices(classes, c_weights)[0]))
        start += phase.duration_s
    return out



def parse_arm(arm: str) -> tuple[str, int | None]:
    """'fifo', 'fair', 'fair+cap8': the policy and an optional per-tenant concurrency cap."""
    policy, sep, cap = arm.partition("+cap")
    if policy not in ("fifo", "fair") or (sep and not cap.isdigit()):
        raise ValueError(f"unknown arm {arm!r}: use fifo, fair, fifo+cap8, fair+cap8, ...")
    return policy, (int(cap) if sep else None)