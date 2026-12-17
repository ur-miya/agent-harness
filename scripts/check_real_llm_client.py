import asyncio
from harness.llm_real import RealLLM

async def main():
    llm = RealLLM.from_env()
    r = await llm.complete(prompt="Summarize in one sentence why retries need bounds.")
    print(r)

asyncio.run(main())