from datetime import timedelta
from temporalio import workflow, activity

@activity.defn
async def ping(x: str) -> str:
    return f"pong:{x}"

@workflow.defn
class JobWorkflow:
    @workflow.run
    async def run(self, job_id: str) -> str:
        return await workflow.execute_activity(
            ping, job_id, start_to_close_timeout=timedelta(seconds=10))