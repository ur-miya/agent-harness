# Part 2: race resolution (simulator, seed=7, n=50 per random family)

Total time 91 s. `ok` means that the outcome follows the documented rule and that history shows no failed workflow task and exactly one terminal event. The 0.3 s pause between steps lasts about 1 s in practice: timers shorter than a second fire after roughly one second on this Temporal server.

## Families

| family | n | ok | succeeded | cancelled | timed_out | priority_evidence | task_failures |
|---|---|---|---|---|---|---|---|
| approve_vs_cancel_gap | 50 | 50 | 17 | 33 | 0 | 1 | 0 |
| approve_vs_cancel_nogap | 50 | 50 | 28 | 22 | 0 | 2 | 0 |
| approve_vs_deadline | 50 | 50 | 23 | 0 | 27 | 3 | 0 |
| batched_same_task | 10 | 10 | 0 | 10 | 0 | 5 | 0 |

## Approve vs cancel, with pause between steps

| offset | range | n | succeeded | cancelled | timed_out | rule_ok |
|---|---|---|---|---|---|---|
| cancel minus approve, with pause (s) | (-0.201, 0.0] | 7 | 0 | 7 | 0 | 7 |
| cancel minus approve, with pause (s) | (0.0, 0.5] | 16 | 0 | 16 | 0 | 16 |
| cancel minus approve, with pause (s) | (0.5, 0.9] | 14 | 4 | 10 | 0 | 14 |
| cancel minus approve, with pause (s) | (0.9, 1.1] | 5 | 5 | 0 | 0 | 5 |
| cancel minus approve, with pause (s) | (1.1, 1.3] | 4 | 4 | 0 | 0 | 4 |
| cancel minus approve, with pause (s) | (1.3, 1.7] | 4 | 4 | 0 | 0 | 4 |

## Approve vs cancel, without pause

| offset | range | n | succeeded | cancelled | timed_out | rule_ok |
|---|---|---|---|---|---|---|
| cancel minus approve, no pause (s) | (-0.151, -0.03] | 15 | 0 | 15 | 0 | 15 |
| cancel minus approve, no pause (s) | (-0.03, 0.03] | 8 | 1 | 7 | 0 | 8 |
| cancel minus approve, no pause (s) | (0.03, 0.1] | 11 | 11 | 0 | 0 | 11 |
| cancel minus approve, no pause (s) | (0.1, 0.2] | 8 | 8 | 0 | 0 | 8 |
| cancel minus approve, no pause (s) | (0.2, 0.35] | 8 | 8 | 0 | 0 | 8 |

## Approve vs deadline

| offset | range | n | succeeded | cancelled | timed_out | rule_ok |
|---|---|---|---|---|---|---|
| approve minus deadline (s) | (-0.301, -0.1] | 13 | 13 | 0 | 0 | 13 |
| approve minus deadline (s) | (-0.1, 0.0] | 11 | 10 | 0 | 1 | 11 |
| approve minus deadline (s) | (0.0, 0.1] | 10 | 0 | 0 | 10 | 10 |
| approve minus deadline (s) | (0.1, 0.3] | 16 | 0 | 0 | 16 | 16 |
