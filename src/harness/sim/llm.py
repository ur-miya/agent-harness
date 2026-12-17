import asyncio
import hashlib
from harness.llm_types import LLMResult
from harness.sim.params import SimParams, check_faults, latency_for

class SimLLM:
    def __init__(self, params: SimParams):
        self.params = params

    async def complete(self, *, job_id: str, step: str, attempt: int,
                       prompt: str, max_tokens: int = 1024) -> LLMResult:
        delay = latency_for(self.params, job_id, step, attempt)
        await asyncio.sleep(delay)
        check_faults(self.params, job_id, step, attempt)
        digest = hashlib.sha256(prompt.encode()).hexdigest()[:16]
        return LLMResult(
            text=f"[simulated:{step}] {digest}",
            prompt_tokens=len(prompt) // 4 + 1,
            completion_tokens=min(self.params.completion_tokens, max_tokens),
            latency_s=delay,
            simulated=True,
        )