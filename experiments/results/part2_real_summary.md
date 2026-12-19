# Part 2: real LLM run (model qwen3.8-27b, N=3 per scenario)

Total time 79 s. Real-model results only; the simulator results are reported separately.

| scenario | run | state | waited_for_approval | total_s | stop_s | extract_info_s | generate_draft_s | draft_completion_tok | draft_finish | publications | late_results | event_latency_s | ok |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| real_approve_on_time | 1 | SUCCEEDED | True | 9.49 | nan | 3.48 | 4.54 | 337 | stop | 1 | 0 | 0.0033 | True |
| real_approve_on_time | 2 | SUCCEEDED | True | 10.622 | nan | 3.95 | 5.25 | 379 | stop | 1 | 0 | 0.0031 | True |
| real_approve_on_time | 3 | SUCCEEDED | True | 9.687 | nan | 3.86 | 4.37 | 330 | stop | 1 | 0 | 0.0039 | True |
| real_auto | 1 | SUCCEEDED | False | 10.649 | nan | 3.85 | 5.45 | 401 | stop | 1 | 0 | nan | True |
| real_auto | 2 | SUCCEEDED | False | 9.616 | nan | 3.73 | 4.62 | 351 | stop | 1 | 0 | nan | True |
| real_auto | 3 | SUCCEEDED | False | 9.79 | nan | 3.43 | 4.93 | 364 | stop | 1 | 0 | nan | True |
| real_cancel_during_llm | 1 | CANCELLED | False | 4.069 | 3.491 | 3.44 | nan | 0 | nan | 0 | 1 | 3.263 | True |
| real_cancel_during_llm | 2 | CANCELLED | False | 3.737 | 3.17 | 3.27 | nan | 0 | nan | 0 | 1 | 3.0605 | True |
| real_cancel_during_llm | 3 | CANCELLED | False | 4.663 | 4.086 | 4.14 | nan | 0 | nan | 0 | 1 | 3.9339 | True |
