from harness.models import AgentAction

APPROVAL_MODES = ("never", "always", "auto")
# Match max_tokens used by the generate_draft activity (steps.py).
DRAFT_MAX_TOKENS = 1024


def draft_needs_review(draft_meta: dict) -> bool:
    if draft_meta.get("finish_reason") == "length":
        return True
    return int(draft_meta.get("completion_tokens") or 0) >= DRAFT_MAX_TOKENS


def decide_after_draft(approval_mode: str, draft_meta: dict) -> AgentAction:
    if approval_mode == "never":
        return "finish"
    if approval_mode == "always":
        return "request_approval"
    if approval_mode == "auto":
        return "request_approval" if draft_needs_review(draft_meta) else "finish"
    raise ValueError(f"unknown approval_mode: {approval_mode!r}")