# Part 2: events, deadlines, duplicates (simulator, N=10 per scenario)

Python 3.13.14, temporalio 1.38.0, total time 66 s.

## Scenarios

| scenario | n | ok | state | outcomes | publications | timeout_lag_s | overshoot_s |
|---|---|---|---|---|---|---|---|
| approve_on_time | 10 | 10/10 | SUCCEEDED x10 | 200:applied | 1.00 ± 0.00 | - | 0.00 ± 0.00 |
| deadline_no_approval | 10 | 10/10 | TIMED_OUT x10 |  | 0.00 ± 0.00 | 0.19 ± 0.04 | 0.07 ± 0.03 |
| duplicate_delivery | 10 | 10/10 | SUCCEEDED x10 | 200:applied 200:duplicate 200:duplicate | 1.00 ± 0.00 | - | 0.00 ± 0.00 |
| late_after_timeout | 10 | 10/10 | TIMED_OUT x10 | 409:late | 0.00 ± 0.00 | - | 0.05 ± 0.02 |
| late_after_cancel | 10 | 10/10 | CANCELLED x10 | 200:applied 409:late 409:late | 0.00 ± 0.00 | - | 0.00 ± 0.00 |
| inappropriate_state | 10 | 10/10 | SUCCEEDED x10 | 200:not_applicable 200:stale 200:applied | 1.00 ± 0.00 | - | 0.00 ± 0.00 |

## Event and transition counters

| metric | value |
|---|---|
| duplicate events (API replies) | 20 |
| late events (HTTP 409) | 30 |
| stale events | 10 |
| not_applicable events | 10 |
| applied events | 40 |
| workflow task failures (invalid transitions) | 0 |
| runs with changed or repeated terminal state | 0 |
| failed runs | 0 |
| Prometheus harness_events_total outcome=duplicate | 20 |
| Prometheus harness_events_total outcome=late | 30 |
| Prometheus harness_events_total outcome=stale | 10 |
| Prometheus harness_events_total outcome=not_applicable | 10 |
| Prometheus harness_events_total outcome=applied | 40 |

## Latency between event receipt and state transition (seconds)

| event | measure | n | p50 | p95 | max |
|---|---|---|---|---|---|
| approval_decision | workflow (receipt -> transition) | 30 | 0.0104 | 0.0491 | 0.0563 |
| approval_decision | client round trip (HTTP ack) | 30 | 0.0353 | 0.0975 | 0.1032 |
| cancel | workflow (receipt -> transition) | 10 | 0.0069 | 0.0335 | 0.0438 |
| cancel | client round trip (HTTP ack) | 10 | 0.0384 | 0.0835 | 0.1042 |
