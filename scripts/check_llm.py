import os, time, json
from openai import OpenAI

client = OpenAI(base_url=os.environ["VLLM_BASE_URL"],
                api_key=os.environ["VLLM_API_KEY"], timeout=120)

def call(label, **extra):
    t0 = time.perf_counter()
    r = client.chat.completions.create(
        model=os.environ["VLLM_MODEL"],
        messages=[{"role": "user", "content": "Summarize in two sentences why idempotency keys matter."}],
        max_tokens=1024, temperature=0.2, **extra,
    )
    dt = time.perf_counter() - t0
    m = r.choices[0].message
    reasoning = getattr(m, "reasoning_content", None) or (m.model_extra or {}).get("reasoning_content")
    print(f"--- {label} ---")
    print("finish_reason:", r.choices[0].finish_reason)
    print("content:", (m.content or "").strip())
    print("has_reasoning:", bool(reasoning), "| completion_tokens:", r.usage.completion_tokens,
          "| latency_s:", round(dt, 2))

call("default")
call("thinking off", extra_body={"chat_template_kwargs": {"enable_thinking": False}})