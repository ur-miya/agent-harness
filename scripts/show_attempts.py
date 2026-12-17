import sys
from harness.metrics_store import fetch_attempts

for r in fetch_attempts(sys.argv[1]):
    print(f"{r['step']:<16} attempt={r['attempt']} outcome={r['outcome']} "
          f"duration_s={r['duration_s']} tokens={r['prompt_tokens']}/{r['completion_tokens']} "
          f"error={r['error_type']}")