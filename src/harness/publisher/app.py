import hashlib
import os
from contextlib import asynccontextmanager

import psycopg
from fastapi import FastAPI, Header, HTTPException
from pydantic import BaseModel

SCHEMA = """
CREATE TABLE IF NOT EXISTS publications (
    publication_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    idempotency_key TEXT NOT NULL UNIQUE,
    job_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    report_sha256 TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS publication_requests (
    id BIGSERIAL PRIMARY KEY,
    idempotency_key TEXT NOT NULL,
    job_id TEXT NOT NULL,
    publication_id UUID,
    duplicate BOOLEAN NOT NULL,
    received_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
"""

def dsn() -> str:
    return os.getenv(
        "PUBLISHER_DSN",
        "postgresql://temporal:temporal-local-only@localhost:5432/publisher",
    )

@asynccontextmanager
async def lifespan(app: FastAPI):
    with psycopg.connect(dsn()) as conn:
        conn.execute(SCHEMA)
    yield

app = FastAPI(title="Publisher (test service)", lifespan=lifespan)

class PublishRequest(BaseModel):
    idempotency_key: str
    job_id: str
    tenant_id: str
    report: str

@app.post("/publications")
def publish(
    body: PublishRequest,
    x_simulate_lost_ack: str | None = Header(default=None),
):
    report_hash = hashlib.sha256(body.report.encode()).hexdigest()
    with psycopg.connect(dsn()) as conn:
        row = conn.execute(
            "INSERT INTO publications (idempotency_key, job_id, tenant_id, report_sha256) "
            "VALUES (%s, %s, %s, %s) "
            "ON CONFLICT (idempotency_key) DO NOTHING RETURNING publication_id",
            (body.idempotency_key, body.job_id, body.tenant_id, report_hash),
        ).fetchone()
        duplicate = row is None
        if duplicate:
            row = conn.execute(
                "SELECT publication_id, report_sha256 FROM publications WHERE idempotency_key = %s",
                (body.idempotency_key,),
            ).fetchone()
            if row[1] != report_hash:
                raise HTTPException(409, "idempotency key reused with a different report")
        publication_id = row[0]
        conn.execute(
            "INSERT INTO publication_requests (idempotency_key, job_id, publication_id, duplicate) "
            "VALUES (%s, %s, %s, %s)",
            (body.idempotency_key, body.job_id, publication_id, duplicate),
        )
    # the transaction is committed here; the side effect is durable
    if x_simulate_lost_ack and os.getenv("PUBLISHER_ALLOW_CHAOS") == "1":
        raise HTTPException(503, "simulated lost acknowledgment (effect committed)")
    return {"publication_id": str(publication_id), "duplicate": duplicate}

@app.get("/stats")
def stats():
    with psycopg.connect(dsn()) as conn:
        pubs = conn.execute("SELECT count(*) FROM publications").fetchone()[0]
        reqs = conn.execute("SELECT count(*) FROM publication_requests").fetchone()[0]
        dups = conn.execute(
            "SELECT count(*) FROM publication_requests WHERE duplicate"
        ).fetchone()[0]
    return {"logical_publications": pubs, "requests": reqs, "duplicate_requests_absorbed": dups}

@app.get("/publications/by-job/{job_id}")
def by_job(job_id: str):
    with psycopg.connect(dsn()) as conn:
        n = conn.execute(
            "SELECT count(*) FROM publications WHERE job_id = %s", (job_id,)
        ).fetchone()[0]
    return {"job_id": job_id, "logical_publications": n}

@app.get("/publications/by-key/{idempotency_key}")
def by_key(idempotency_key: str):
    with psycopg.connect(dsn()) as conn:
        row = conn.execute(
            "SELECT publication_id, job_id, report_sha256 FROM publications "
            "WHERE idempotency_key = %s", (idempotency_key,)).fetchone()
    if row is None:
        raise HTTPException(404, "publication not found")
    return {"publication_id": str(row[0]), "job_id": row[1], "report_sha256": row[2]}