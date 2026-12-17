import asyncio
import hashlib
from harness.sim.params import SimParams, check_faults, latency_for

async def sim_fetch_documents(*, job_id: str, attempt: int, params: SimParams,
                              n_docs: int = 5) -> list[dict]:
    step = "fetch_documents"
    await asyncio.sleep(latency_for(params, job_id, step, attempt))
    check_faults(params, job_id, step, attempt)
    docs = []
    for i in range(n_docs):
        h = hashlib.sha256(f"{job_id}:{i}".encode()).hexdigest()[:12]
        docs.append({"doc_id": f"{job_id}-doc-{i}", "title": f"Document {i}",
                     "text": f"Simulated content {h} for {job_id}."})
    return docs