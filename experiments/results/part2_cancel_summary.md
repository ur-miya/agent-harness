# Part 2: cancellation boundaries (simulator, N=10 per case)

Total time 25 s. Time to stop = from sending the cancel request to observing the terminal state (polling every 0.05 s).

| case | n | ok | state | effect | stop p50 (s) | stop p95 (s) | stop max (s) | wf cancel latency p50 / p95 (s) | late results (0 / 1) |
|---|---|---|---|---|---|---|---|---|---|
| cancel_queued | 10 | 10/10 | CANCELLED x10 | cancelled | 0.123 | 0.15 | 0.15 | 0.0046 / 0.038 | 10 / 0 |
| cancel_waiting | 10 | 10/10 | CANCELLED x10 | cancelled | 0.073 | 0.2057 | 0.212 | 0.0046 / 0.0417 | 10 / 0 |
| cancel_between_steps | 10 | 10/10 | CANCELLED x10 | cancelled | 0.1035 | 0.166 | 0.193 | 0.0274 / 0.0485 | 5 / 5 |
| cancel_during_llm_step | 10 | 10/10 | CANCELLED x10 | cancelled | 2.67 | 2.7571 | 2.772 | 2.5233 / 2.5722 | 0 / 10 |
| cancel_during_publish | 10 | 10/10 | SUCCEEDED x10 | ignored_publication_completed | 4.5195 | 4.681 | 4.744 | - | 10 / 0 |
