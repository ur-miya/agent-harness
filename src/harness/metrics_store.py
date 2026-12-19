import os
import psycopg
from psycopg.rows import dict_row

SCHEMA = """
CREATE TABLE IF NOT EXISTS activity_attempts (
    workflow_id TEXT NOT NULL,
    activity_id TEXT NOT NULL,
    attempt INT NOT NULL,
    job_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    step TEXT NOT NULL,
    kind TEXT NOT NULL,
    started_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    finished_at TIMESTAMPTZ,
    outcome TEXT,
    error_type TEXT,
    duration_s DOUBLE PRECISION,
    prompt_tokens INT,
    completion_tokens INT,
    simulated BOOLEAN,
    PRIMARY KEY (workflow_id, activity_id, attempt)
);
"""

def dsn() -> str:
    return os.getenv("HARNESS_DSN",
                     "postgresql://temporal:temporal-local-only@localhost:5432/harness")

def ensure_schema() -> None:
    with psycopg.connect(dsn()) as conn:
        conn.execute(SCHEMA)
        conn.execute("ALTER TABLE activity_attempts ADD COLUMN IF NOT EXISTS finish_reason TEXT")

def record_start(workflow_id, activity_id, attempt, job_id, tenant_id, step, kind) -> None:
    with psycopg.connect(dsn()) as conn:
        conn.execute(
            "INSERT INTO activity_attempts (workflow_id, activity_id, attempt, job_id, tenant_id, step, kind) "
            "VALUES (%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING",
            (workflow_id, activity_id, attempt, job_id, tenant_id, step, kind))

def record_finish(workflow_id, activity_id, attempt, outcome, error_type, duration_s,
                  prompt_tokens, completion_tokens, simulated, finish_reason=None) -> None:
    with psycopg.connect(dsn()) as conn:
        conn.execute(
            "UPDATE activity_attempts SET finished_at = clock_timestamp(), outcome=%s, error_type=%s, "
            "duration_s=%s, prompt_tokens=%s, completion_tokens=%s, simulated=%s, finish_reason=%s "
            "WHERE workflow_id=%s AND activity_id=%s AND attempt=%s",
            (outcome, error_type, duration_s, prompt_tokens, completion_tokens, simulated,
             finish_reason, workflow_id, activity_id, attempt))

def fetch_attempts(job_id: str) -> list[dict]:
    with psycopg.connect(dsn(), row_factory=dict_row) as conn:
        return conn.execute(
            "SELECT * FROM activity_attempts WHERE job_id=%s ORDER BY started_at", (job_id,)
        ).fetchall()