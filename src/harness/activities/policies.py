from datetime import timedelta
from temporalio.common import RetryPolicy

NON_RETRYABLE = ["PermanentError"]

def _retry(max_attempts: int, initial_s: float = 1.0, max_interval_s: float = 10.0) -> RetryPolicy:
    return RetryPolicy(
        initial_interval=timedelta(seconds=initial_s),
        backoff_coefficient=2.0,
        maximum_interval=timedelta(seconds=max_interval_s),
        maximum_attempts=max_attempts,
        non_retryable_error_types=NON_RETRYABLE,
    )

ACTIVITY_OPTIONS = {
    "fetch_documents": dict(
        start_to_close_timeout=timedelta(seconds=30),
        heartbeat_timeout=timedelta(seconds=15),
        retry_policy=_retry(4),
    ),
    "extract_info": dict(
        start_to_close_timeout=timedelta(seconds=120),
        heartbeat_timeout=timedelta(seconds=15),
        retry_policy=_retry(4),
    ),
    "generate_draft": dict(
        start_to_close_timeout=timedelta(seconds=120),
        heartbeat_timeout=timedelta(seconds=15),
        retry_policy=_retry(4),
    ),
    "publish_report": dict(
        start_to_close_timeout=timedelta(seconds=30),
        heartbeat_timeout=timedelta(seconds=15),
        retry_policy=_retry(5, max_interval_s=15.0),
    ),
    "reconcile_publication": dict(
        start_to_close_timeout=timedelta(seconds=30),
        heartbeat_timeout=timedelta(seconds=15),
        retry_policy=_retry(3, max_interval_s=5.0),
    ),
}