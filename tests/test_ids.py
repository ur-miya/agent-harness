from harness.ids import make_job_id

def test_same_key_same_job_id():
    assert make_job_id("t1", "k1") == make_job_id("t1", "k1")

def test_different_tenant_or_key_different_job_id():
    assert make_job_id("t1", "k1") != make_job_id("t2", "k1")
    assert make_job_id("t1", "k1") != make_job_id("t1", "k2")