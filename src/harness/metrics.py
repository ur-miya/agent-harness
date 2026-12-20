from prometheus_client import Counter, Gauge, Histogram, start_http_server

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
JOBS_REJECTED = Counter(
    "harness_jobs_rejected_total", "Create requests rejected by admission control",
    ["tenant_id", "reason"])
SCHED_QUEUED_TOTAL = Gauge("harness_sched_queue_length", "Step requests waiting for a slot")
SCHED_ACTIVE_TOTAL = Gauge("harness_sched_active_steps", "Steps holding an execution slot")
SCHED_OLDEST_AGE = Gauge(
    "harness_sched_oldest_queued_age_seconds", "Age of the oldest queued step request")
SCHED_QUEUED = Gauge(
    "harness_sched_queue_length_by_tenant", "Queued step requests by tenant", ["tenant_id"])
SCHED_ACTIVE = Gauge(
    "harness_sched_active_steps_by_tenant", "Active steps by tenant", ["tenant_id"])
SCHED_GRANTED_COST = Counter(
    "harness_sched_granted_cost_seconds_total", "Estimated work granted, by tenant",
    ["tenant_id"])
SCHED_GRANTED_STEPS = Counter(
    "harness_sched_granted_steps_total", "Steps granted a slot, by tenant", ["tenant_id"])
SCHED_LEASES_EXPIRED = Counter(
    "harness_sched_leases_expired_total", "Slots reclaimed because the lease expired")

def start_metrics_server(port: int) -> None:
    start_http_server(port)