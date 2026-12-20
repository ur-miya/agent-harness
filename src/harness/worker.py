import asyncio
from temporalio.client import Client
from temporalio.worker import Worker

from harness.config import TASK_QUEUE, TEMPORAL_ADDRESS
from harness.logging_setup import configure_logging, get_logger
from harness.activities.steps import extract_info, fetch_documents, generate_draft, publish_report, reconcile_publication
from harness.workflows.job import JobWorkflow #, ping
import os
from harness import metrics_store
from harness.metrics import start_metrics_server
from harness.scheduler.dispatcher import DispatcherWorkflow

async def main() -> None:
    configure_logging()
    metrics_store.ensure_schema()
    start_metrics_server(int(os.getenv("WORKER_METRICS_PORT", "9100")))
    client = await Client.connect(TEMPORAL_ADDRESS)
    # worker = Worker(client, task_queue=TASK_QUEUE, workflows=[JobWorkflow], activities=[ping])
    worker = Worker(
        client, task_queue=TASK_QUEUE, workflows=[JobWorkflow, DispatcherWorkflow],
        activities=[fetch_documents, extract_info, generate_draft, publish_report, reconcile_publication],
    )
    get_logger().info("worker_started", task_queue=TASK_QUEUE)
    await worker.run()

if __name__ == "__main__":
    asyncio.run(main())