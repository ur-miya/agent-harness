import asyncio
from temporalio.client import Client
from temporalio.worker import Worker
from harness.workflows.job import JobWorkflow, ping

TASK_QUEUE = "jobs"

async def main() -> None:
    client = await Client.connect("localhost:7233")
    worker = Worker(
        client,
        task_queue=TASK_QUEUE,
        workflows=[JobWorkflow],
        activities=[ping],
    )
    print("worker started")
    await worker.run()

if __name__ == "__main__":
    asyncio.run(main())