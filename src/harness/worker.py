import asyncio
from temporalio.client import Client
from temporalio.worker import Worker

from harness.config import TASK_QUEUE, TEMPORAL_ADDRESS
from harness.logging_setup import configure_logging, get_logger
from harness.workflows.job import JobWorkflow, ping

async def main() -> None:
    configure_logging()
    client = await Client.connect(TEMPORAL_ADDRESS)
    worker = Worker(client, task_queue=TASK_QUEUE, workflows=[JobWorkflow], activities=[ping])
    get_logger().info("worker_started", task_queue=TASK_QUEUE)
    await worker.run()

if __name__ == "__main__":
    asyncio.run(main())