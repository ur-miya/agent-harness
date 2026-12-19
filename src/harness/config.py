import os

TEMPORAL_ADDRESS = os.getenv("TEMPORAL_ADDRESS", "localhost:7233")
TASK_QUEUE = "jobs"
EVENT_RPC_TIMEOUT_S = float(os.getenv("EVENT_RPC_TIMEOUT_S", "10"))