# Part 2: worker restart while waiting (simulator, N=10 per scenario)

Total time 50 s. `resume_s` is the time from the worker becoming ready to the first answered status query (restart_then_approve) or to the terminal state (deadline_passes_while_down).

| scenario | n | ok | resume_p50_s | resume_p95_s | resume_max_s | publications | task_failures |
|---|---|---|---|---|---|---|---|
| restart_then_approve | 10 | 10 | 7.228 | 7.458 | 7.633 | 10 | 0 |
| deadline_passes_while_down | 10 | 10 | 0.372 | 2.4 | 2.426 | 0 | 0 |
