| scenario | n | state | duration_s | recovery_s | attempts | interrupted | repeated_llm | duplicates_max | extra_tokens_est | tokens_reported |
|---|---|---|---|---|---|---|---|---|---|---|
| real_control | 3 | SUCCEEDED x3 | 6.23 ± 0.62 | - | 4.00 ± 0.00 | 0.00 ± 0.00 | 0.00 ± 0.00 | 0 | 0.00 ± 0.00 | 969.33 ± 75.04 |
| real_kill_short_downtime | 3 | SUCCEEDED x3 | 24.07 ± 1.48 | 10.74 ± 0.05 | 5.00 ± 0.00 | 1.00 ± 0.00 | 1.00 ± 0.00 | 0 | 597.67 ± 107.52 | 1024.67 ± 135.98 |
| real_kill_long_downtime | 3 | SUCCEEDED x3 | 33.60 ± 1.86 | 0.08 ± 0.01 | 5.00 ± 0.00 | 1.00 ± 0.00 | 1.00 ± 0.00 | 0 | 627.00 ± 10.15 | 1090.00 ± 24.52 |