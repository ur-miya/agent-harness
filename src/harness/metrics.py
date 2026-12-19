from prometheus_client import Counter, Histogram, start_http_server

ACTIVITY_ATTEMPTS = Counter(
    "harness_activity_attempts_total", "Finished activity attempts", ["step", "outcome"])
ACTIVITY_DURATION = Histogram(
    "harness_activity_duration_seconds", "Activity attempt duration", ["step"],
    buckets=(0.1, 0.5, 1, 2, 5, 10, 30, 60, 120))
LLM_TOKENS = Counter(
    "harness_llm_tokens_total", "LLM tokens", ["direction", "simulated"])
PUBLISH_DUPLICATES = Counter(
    "harness_publish_duplicates_absorbed_total", "Publish requests absorbed as duplicates")
JOBS_CREATED = Counter("harness_jobs_created_total", "Jobs created", ["tenant_id"])
JOBS_DUPLICATE_CREATES = Counter(
    "harness_job_duplicate_creates_total", "Create requests absorbed by idempotency")
LLM_FINISH = Counter(
    "harness_llm_finish_reason_total", "LLM completions by finish reason", ["step", "reason"])
EVENTS = Counter(
    "harness_events_total", "External events by type and outcome", ["type", "outcome"])
EVENTS_INVALID = Counter(
    "harness_events_invalid_total", "Events rejected as invalid (HTTP 422)")
EVENT_ACK_SECONDS = Histogram(
    "harness_event_ack_seconds", "API round trip of an accepted event",
    buckets=(0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10))

def start_metrics_server(port: int) -> None:
    start_http_server(port)