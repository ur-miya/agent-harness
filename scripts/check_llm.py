import os, time
from openai import OpenAI

client = OpenAI(base_url=os.environ["VLLM_BASE_URL"],
                api_key=os.environ["VLLM_API_KEY"], timeout=60)
t0 = time.perf_counter()
r = client.chat.completions.create(
    model=os.environ["VLLM_MODEL"],
    messages=[{"role": "user", "content": "Reply with one short sentence."}],
    max_tokens=64, temperature=0.2,
)
dt = time.perf_counter() - t0
print(r.choices[0].message.content)
print("latency_s:", round(dt, 2), "usage:", r.usage)