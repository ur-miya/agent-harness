import hashlib

def make_job_id(tenant_id: str, idempotency_key: str) -> str:
    raw = f"{tenant_id}\x1f{idempotency_key}".encode()
    return "job-" + hashlib.sha256(raw).hexdigest()[:20]