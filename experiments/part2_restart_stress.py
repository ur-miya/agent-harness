import asyncio
import sys
import uuid
from datetime import timedelta

from temporalio.api.enums.v1 import EventType
from temporalio.client import Client
from temporalio.worker import Worker

from harness.config import TEMPORAL_ADDRESS
from harness.workflows.job import JobWorkflow
from tests.test_workflow_events import decision, job, make_mocks, wait_for_approval


async def one(client: Client) -> tuple[bool, str]:
    state = {"calls": {}, "draft_payloads": [], "draft_meta": {}}
    tq = f"stress-{uuid.uuid4().hex[:8]}"
    patience = timedelta(seconds=60)
    async with Worker(client, task_queue=tq, workflows=[JobWorkflow],
                      activities=make_mocks(state), max_cached_workflows=0):
        handle = await client.start_workflow(
            JobWorkflow.run, job(), id=f"stress-{uuid.uuid4()}", task_queue=tq)
        approval_id = await wait_for_approval(handle)
    async with Worker(client, task_queue=tq, workflows=[JobWorkflow],
                      activities=make_mocks(state), max_cached_workflows=0):
        await handle.query(JobWorkflow.get_approval, rpc_timeout=patience)
        await handle.query(JobWorkflow.get_state, rpc_timeout=patience)
        await handle.execute_update(JobWorkflow.submit_event, decision("e1", approval_id),
                                    rpc_timeout=patience)
        try:
            res = await asyncio.wait_for(handle.result(), 20)
            return res.state == "SUCCEEDED", res.state
        except asyncio.TimeoutError:
            hist = await handle.fetch_history()
            names = [EventType.Name(e.event_type).replace("EVENT_TYPE_", "")
                     for e in hist.events]
            await handle.terminate("stress cleanup")
            return False, "STUCK " + ",".join(names[-6:])


async def main(n: int) -> None:
    client = await Client.connect(TEMPORAL_ADDRESS)
    bad = 0
    for i in range(1, n + 1):
        ok, info = await one(client)
        if not ok:
            bad += 1
            print(f"run {i}: {info}", flush=True)
        elif i % 10 == 0:
            print(f"{i} done", flush=True)
    print(f"stuck or failed: {bad}/{n} on the real Temporal server")


if __name__ == "__main__":
    asyncio.run(main(int(sys.argv[1]) if len(sys.argv) > 1 else 100))