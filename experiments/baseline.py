import asyncio
import uuid

import pandas as pd
from temporalio.client import Client

from experiments.lib import (RESULTS, assert_port_free, collect, make_publisher, make_worker,
                             start_job, wait_result)
from harness import metrics_store
from harness.config import TEMPORAL_ADDRESS

async def main(runs: int = 3) -> None:
    for port in (8001, 9100):
        assert_port_free(port)
    metrics_store.ensure_schema()
    pub, worker = make_publisher(), make_worker()
    rows = []
    try:
        pub.start()
        t_ready = worker.start()
        client = await Client.connect(TEMPORAL_ADDRESS)
        for i in range(runs):
            job_id = f"exp-base-{uuid.uuid4().hex[:8]}"
            await start_job(client, job_id, sim={"latency_s": 1.0})
            await wait_result(client, job_id)
            m = await collect(client, job_id)
            m.update(scenario="baseline", run=i + 1)
            rows.append(m)
    finally:
        worker.kill()
        pub.kill()
    df = pd.DataFrame(rows)
    RESULTS.mkdir(parents=True, exist_ok=True)
    df.to_csv(RESULTS / "part1_baseline.csv", index=False)
    print(df.drop(columns=["job_id"]).to_string(index=False))

if __name__ == "__main__":
    asyncio.run(main())