import asyncio
import sys

from temporalio.api.enums.v1 import EventType
from temporalio.client import Client

from harness.config import TEMPORAL_ADDRESS


async def main(job_id: str) -> None:
    client = await Client.connect(TEMPORAL_ADDRESS)
    history = await client.get_workflow_handle(job_id).fetch_history()
    t0 = None
    for ev in history.events:
        t = ev.event_time.seconds + ev.event_time.nanos / 1e9
        t0 = t if t0 is None else t0
        name = EventType.Name(ev.event_type).replace("EVENT_TYPE_", "")
        extra = ""
        if name == "ACTIVITY_TASK_SCHEDULED":
            extra = ev.activity_task_scheduled_event_attributes.activity_type.name
        print(f"{t - t0:8.3f}  {name}  {extra}")


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1]))