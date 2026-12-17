class TransientError(Exception):
    """Retryable failure: timeout, 5xx, rate limit, connection loss."""

class PermanentError(Exception):
    """Non-retryable failure: invalid input, 4xx, invalid agent action."""