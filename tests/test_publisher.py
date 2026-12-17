import uuid
import psycopg
import pytest
from fastapi.testclient import TestClient

from harness.publisher import app as publisher

try:
    psycopg.connect(publisher.dsn(), connect_timeout=2).close()
    DB_OK = True
except Exception:
    DB_OK = False

pytestmark = pytest.mark.skipif(not DB_OK, reason="publisher database is not available")

def body(key, report="report text"):
    return {"idempotency_key": key, "job_id": f"job-{key}", "tenant_id": "t1", "report": report}

def test_same_key_returns_same_publication():
    key = uuid.uuid4().hex
    with TestClient(publisher.app) as c:
        a = c.post("/publications", json=body(key)).json()
        b = c.post("/publications", json=body(key)).json()
        assert a["publication_id"] == b["publication_id"]
        assert (a["duplicate"], b["duplicate"]) == (False, True)
        assert c.get(f"/publications/by-job/job-{key}").json()["logical_publications"] == 1

def test_same_key_different_report_is_conflict():
    key = uuid.uuid4().hex
    with TestClient(publisher.app) as c:
        assert c.post("/publications", json=body(key, "a")).status_code == 200
        assert c.post("/publications", json=body(key, "b")).status_code == 409

def test_lost_ack_then_retry_creates_no_duplicate(monkeypatch):
    monkeypatch.setenv("PUBLISHER_ALLOW_CHAOS", "1")
    key = uuid.uuid4().hex
    with TestClient(publisher.app) as c:
        r1 = c.post("/publications", json=body(key), headers={"X-Simulate-Lost-Ack": "1"})
        assert r1.status_code == 503
        r2 = c.post("/publications", json=body(key))
        assert r2.status_code == 200 and r2.json()["duplicate"] is True
        assert c.get(f"/publications/by-job/job-{key}").json()["logical_publications"] == 1