# Part 3 worker restart with a non-empty dispatcher queue

30 scheduled jobs per run (3 tenants, steps of 1.5 s), 4 slots, worker down for 8.0 s in the kill arm, seeds 301,302,303. Values are mean and sd over runs.

| metric | control | kill |
|---|---|---|
| runs | 3 | 3 |
| jobs per run | 30 | 30 |
| jobs succeeded (total) | 90 of 90 | 90 of 90 |
| logical publications (total) | 90 | 90 |
| duplicate logical publications | 0 | 0 |
| interrupted attempts per run | 0.00 ± 0.00 | 3.00 ± 1.73 |
| repeated LLM calls per run | 0.00 ± 0.00 | 0.00 ± 0.00 |
| repeated tool calls per run | 0.00 ± 0.00 | 3.00 ± 1.73 |
| repeated publish calls per run | 0.00 ± 0.00 | 0.00 ± 0.00 |
| time to finish all jobs, s | 46.57 ± 0.57 | 62.40 ± 2.86 |
| queued / active at the kill | - | 26.00 ± 0.00 / 4.00 ± 0.00 |
| first resumed attempt after worker ready, s | - | 3.26 ± 2.56 |
| first new slot grant after worker ready, s | - | 2.27 ± 3.93 |
| samples above the slot limit | 0 | 0 |
| max active steps seen | 4 | 4 |
| lease expirations | 0 | 0 |
| active / queued at the end (max) | 0 / 0 | 0 / 0 |
