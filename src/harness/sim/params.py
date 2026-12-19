import hashlib
from pydantic import BaseModel, Field
from harness.errors import PermanentError, TransientError

class SimParams(BaseModel):
    seed: int = 0
    latency_s: float = Field(0.05, ge=0)
    latency_jitter_s: float = Field(0.0, ge=0)
    transient_error_rate: float = Field(0.0, ge=0, le=1)
    fail_first_attempts: int = Field(0, ge=0)
    permanent_error_steps: list[str] = []
    completion_tokens: int = Field(200, ge=0)
    # added for lost ack simulation
    lost_ack_first_attempts: int = Field(0, ge=0)
    # add for inter step delay simulation
    inter_step_delay_s: float = Field(0.0, ge=0)
    # outage of the publisher before the request is sent (effect is NOT committed)
    publish_fail_first_attempts: int = Field(0, ge=0)
    # failures of the reconciliation lookup itself (outcome stays unknown)
    reconcile_fail_first_attempts: int = Field(0, ge=0)

def _unit(seed: int, *parts) -> float:
    raw = ":".join(str(x) for x in (seed, *parts)).encode()
    return int.from_bytes(hashlib.sha256(raw).digest()[:8], "big") / 2**64

def latency_for(p: SimParams, job_id: str, step: str, attempt: int) -> float:
    return p.latency_s + p.latency_jitter_s * _unit(p.seed, "lat", job_id, step, attempt)

def check_faults(p: SimParams, job_id: str, step: str, attempt: int) -> None:
    if step in p.permanent_error_steps:
        raise PermanentError(f"simulated permanent error in {step}")
    if attempt <= p.fail_first_attempts:
        raise TransientError(f"simulated transient error in {step} (attempt {attempt})")
    if _unit(p.seed, "err", job_id, step, attempt) < p.transient_error_rate:
        raise TransientError(f"simulated random transient error in {step} (attempt {attempt})")