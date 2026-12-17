import httpx
import openai
import pytest

from harness.errors import PermanentError, TransientError
from harness.llm_real import map_openai_error
from harness.sim.llm import SimLLM
from harness.sim.params import SimParams, check_faults
from harness.sim.tools import sim_fetch_documents

def test_fail_first_attempts_then_succeed():
    p = SimParams(fail_first_attempts=2)
    for attempt in (1, 2):
        with pytest.raises(TransientError):
            check_faults(p, "j1", "draft", attempt)
    check_faults(p, "j1", "draft", 3)

def test_permanent_error_step():
    p = SimParams(permanent_error_steps=["extract"])
    with pytest.raises(PermanentError):
        check_faults(p, "j1", "extract", 1)
    check_faults(p, "j1", "draft", 1)

def test_random_faults_are_deterministic():
    p = SimParams(seed=7, transient_error_rate=0.5)
    def outcome(a):
        try:
            check_faults(p, "j1", "draft", a)
            return "ok"
        except TransientError:
            return "err"
    first = [outcome(a) for a in range(1, 30)]
    second = [outcome(a) for a in range(1, 30)]
    assert first == second and {"ok", "err"} <= set(first)

async def test_sim_llm_is_deterministic():
    llm = SimLLM(SimParams(latency_s=0, completion_tokens=50))
    a = await llm.complete(job_id="j1", step="draft", attempt=1, prompt="hello")
    b = await llm.complete(job_id="j1", step="draft", attempt=1, prompt="hello")
    assert a.text == b.text and a.completion_tokens == 50 and a.simulated

async def test_sim_documents_stable():
    p = SimParams(latency_s=0)
    d1 = await sim_fetch_documents(job_id="j1", attempt=1, params=p)
    d2 = await sim_fetch_documents(job_id="j1", attempt=1, params=p)
    assert d1 == d2 and len(d1) == 5

def _status_error(cls, code):
    resp = httpx.Response(code, request=httpx.Request("POST", "http://x"))
    return cls("err", response=resp, body=None)

def test_openai_error_mapping():
    assert isinstance(map_openai_error(_status_error(openai.InternalServerError, 503)), TransientError)
    assert isinstance(map_openai_error(_status_error(openai.RateLimitError, 429)), TransientError)
    assert isinstance(map_openai_error(_status_error(openai.BadRequestError, 400)), PermanentError)