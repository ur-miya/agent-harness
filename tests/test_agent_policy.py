from typing import get_args

import pytest

from harness.agent_policy import APPROVAL_MODES, decide_after_draft
from harness.models import AgentAction


@pytest.mark.parametrize("meta", [{}, {"finish_reason": "length"}, {"completion_tokens": 1024}])
def test_never_always_finishes(meta):
    assert decide_after_draft("never", meta) == "finish"


@pytest.mark.parametrize("meta", [{}, {"finish_reason": "stop"}])
def test_always_requests_approval(meta):
    assert decide_after_draft("always", meta) == "request_approval"


def test_auto_finishes_for_normal_draft():
    meta = {"finish_reason": "stop", "completion_tokens": 200}
    assert decide_after_draft("auto", meta) == "finish"


def test_auto_requests_approval_when_truncated_by_finish_reason():
    assert decide_after_draft("auto", {"finish_reason": "length"}) == "request_approval"


def test_auto_requests_approval_when_token_limit_reached():
    assert decide_after_draft("auto", {"completion_tokens": 1024}) == "request_approval"


def test_auto_ignores_missing_or_empty_fields():
    assert decide_after_draft("auto", {}) == "finish"
    assert decide_after_draft("auto", {"finish_reason": None, "completion_tokens": None}) == "finish"


def test_unknown_mode_raises():
    with pytest.raises(ValueError):
        decide_after_draft("sometimes", {})


def test_outputs_are_valid_agent_actions():
    metas = [{}, {"finish_reason": "length"}, {"completion_tokens": 1024}]
    for mode in APPROVAL_MODES:
        for meta in metas:
            assert decide_after_draft(mode, meta) in get_args(AgentAction)