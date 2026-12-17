import dataclasses
import pytest
from temporalio.testing import ActivityEnvironment

from harness.activities.steps import StepInput, extract_info, fetch_documents, generate_draft
from harness.errors import PermanentError, TransientError

async def run(fn, inp, attempt=1):
    env = ActivityEnvironment()
    env.info = dataclasses.replace(env.info, attempt=attempt)
    return await env.run(fn, inp)

def make(sim=None, payload=None):
    return StepInput(job_id="j1", tenant_id="t1", mode="sim",
                     sim={"latency_s": 0, **(sim or {})}, payload=payload or {})

async def test_fetch_fails_first_attempt_then_succeeds():
    inp = make({"fail_first_attempts": 1})
    with pytest.raises(TransientError):
        await run(fetch_documents, inp, attempt=1)
    docs = await run(fetch_documents, inp, attempt=2)
    assert len(docs) == 5

async def test_extract_and_draft_report_token_usage():
    docs = await run(fetch_documents, make())
    facts = await run(extract_info, make(payload={"documents": docs}))
    assert facts["completion_tokens"] > 0 and facts["simulated"] is True
    draft = await run(generate_draft, make(payload={"facts": facts["facts"]}))
    assert draft["draft"].startswith("[simulated:generate_draft]")

async def test_permanent_error_is_not_a_transient_error():
    inp = make({"permanent_error_steps": ["generate_draft"]}, {"facts": "x"})
    with pytest.raises(PermanentError):
        await run(generate_draft, inp)