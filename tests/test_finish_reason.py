import uuid

import psycopg
import pytest

from harness import metrics_store

def _db_available() -> bool:
    try:
        psycopg.connect(metrics_store.dsn(), connect_timeout=2).close()
        return True
    except Exception:
        return False

pytestmark = pytest.mark.skipif(not _db_available(), reason="Postgres is not available")

def test_finish_reason_is_stored_in_attempt_log():
    metrics_store.ensure_schema()
    job = f"t-{uuid.uuid4().hex[:8]}"
    metrics_store.record_start(job, "1", 1, job, "t1", "generate_draft", "llm")
    metrics_store.record_finish(job, "1", 1, "success", None, 0.5, 10, 20, False, "length")
    assert metrics_store.fetch_attempts(job)[0]["finish_reason"] == "length"