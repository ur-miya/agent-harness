import os
import time

from openai import APIConnectionError, APIStatusError, APITimeoutError, AsyncOpenAI

from harness.errors import PermanentError, TransientError
from harness.llm_types import LLMResult

def map_openai_error(e: Exception) -> Exception:
    if isinstance(e, (APIConnectionError, APITimeoutError)):
        return TransientError(f"connection/timeout: {e}")
    if isinstance(e, APIStatusError):
        if e.status_code in (408, 409, 429) or e.status_code >= 500:
            return TransientError(f"http {e.status_code}: {e}")
        return PermanentError(f"http {e.status_code}: {e}")
    return e

class RealLLM:
    def __init__(self, base_url: str, api_key: str, model: str,
                 thinking: bool = False, timeout: float = 120.0):
        # max_retries=0: retries must be visible to and controlled by Temporal
        self._client = AsyncOpenAI(base_url=base_url, api_key=api_key,
                                   timeout=timeout, max_retries=0)
        self.model = model
        self.thinking = thinking

    @classmethod
    def from_env(cls) -> "RealLLM":
        return cls(
            base_url=os.environ["VLLM_BASE_URL"],
            api_key=os.environ["VLLM_API_KEY"],
            model=os.environ["VLLM_MODEL"],
            thinking=os.getenv("LLM_THINKING", "off").lower() == "on",
            timeout=float(os.getenv("LLM_TIMEOUT_S", "90")),
        )

    async def complete(self, *, prompt: str, max_tokens: int = 1024,
                       temperature: float = 0.2, **_ignored) -> LLMResult:
        t0 = time.perf_counter()
        try:
            r = await self._client.chat.completions.create(
                model=self.model,
                messages=[{"role": "user", "content": prompt}],
                max_tokens=max_tokens,
                temperature=temperature,
                extra_body={"chat_template_kwargs": {"enable_thinking": self.thinking}},
            )
        except Exception as e:
            raise map_openai_error(e) from e
        choice = r.choices[0]
        return LLMResult(
            text=(choice.message.content or "").strip(),
            prompt_tokens=r.usage.prompt_tokens,
            completion_tokens=r.usage.completion_tokens,
            latency_s=time.perf_counter() - t0,
            finish_reason=choice.finish_reason,
        )