import json
import logging

from harness.logging_setup import configure_logging, get_logger


def test_structured_and_workflow_logs_are_json_with_correlation_fields(capsys):
    configure_logging()
    get_logger(job_id="j1", tenant_id="t1", step="extract_info", attempt=2).info("step_started")
    logging.getLogger("temporalio.workflow").info("state_transition job_id=j1 QUEUED -> RUNNING")
    lines = [json.loads(x) for x in capsys.readouterr().out.splitlines() if x.strip()]
    step = next(x for x in lines if x["event"] == "step_started")
    assert (step["job_id"], step["step"], step["attempt"]) == ("j1", "extract_info", 2)
    wf = next(x for x in lines if x["event"].startswith("state_transition"))
    assert wf["level"] == "info" and "j1" in wf["event"]