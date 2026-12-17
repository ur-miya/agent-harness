import asyncio, sys, uuid
from temporalio.client import Client
from harness.workflows.job import JobWorkflow

async def main() -> None:
    client = await Client.connect("localhost:7233")
    job_id = sys.argv[1] if len(sys.argv) > 1 else f"job-{uuid.uuid4().hex[:8]}"
    result = await client.execute_workflow(
        JobWorkflow.run, job_id, id=job_id, task_queue="jobs"
    )
    print(job_id, "->", result)

if __name__ == "__main__":
    asyncio.run(main())