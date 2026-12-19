import httpx
import pytest
from openai import APIConnectionError, APIStatusError, APITimeoutError

from harness.activities.policies import ACTIVITY_OPTIONS
from harness.errors import PermanentError, TransientError
from harness.llm_real import RealLLM, map_openai_error

REQ = httpx.Request("POST", "http://x/v1/chat/completions")

def status_error(code: int) -> APIStatusError:
    return APIStatusError("boom", response=httpx.Response(code, request=REQ), body=None)

@pytest.mark.parametrize("code", [408, 409, 429, 500, 503])
def test_retryable_status_codes_are_transient(code):
    assert isinstance(map_openai_error(status_error(code)), TransientError)

@pytest.mark.parametrize("code", [400, 401, 403, 404, 422])
def test_client_errors_are_permanent(code):
    assert isinstance(map_openai_error(status_error(code)), PermanentError)

def test_timeout_and_connection_errors_are_transient():
    assert isinstance(map_openai_error(APITimeoutError(request=REQ)), TransientError)
    assert isinstance(map_openai_error(APIConnectionError(request=REQ)), TransientError)

def test_client_timeout_is_below_activity_start_to_close(monkeypatch):
    monkeypatch.setenv("VLLM_BASE_URL", "http://localhost:1/v1")
    monkeypatch.setenv("VLLM_API_KEY", "test")
    monkeypatch.setenv("VLLM_MODEL", "m")
    monkeypatch.delenv("LLM_TIMEOUT_S", raising=False)
    client_timeout = float(RealLLM.from_env()._client.timeout)
    for step in ("extract_info", "generate_draft"):
        limit = ACTIVITY_OPTIONS[step]["start_to_close_timeout"].total_seconds()
        assert client_timeout < limit