# Part 3: FIFO vs FAIR under overload (simulator)

```
started: 2026-12-20 15:28:45
seeds: [104, 105]
arms: ['fifo', 'fair']
scale: 1.0
deadline_scale: 1.0
max_active: 16
max_queued: 60
max_queued_per_tenant: 20
tenant_cap: None
quantum_s: 5.0
overhead_s: 0.5
tenants: {'noisy': 0.6, 'quiet-b': 0.25, 'quiet-c': 0.15}
mix: {'short': 0.7, 'long': 0.3}
merged_with: part3_load
temporalio: 1.38.0
python: 3.13.14
platform: Windows-11-10.0.26300-SP0
cpus: 8
```

Estimated capacity: 1.12 jobs/s at 16 slots (mean work 14.3 slot-seconds per job, including a measured overhead of 0.50 s per step). Phases: steady 60 s at 0.5x capacity, burst 40 s at 2x capacity, recovery 120 s at 0.5x capacity. Deadlines: short 60 s, long 300 s.

## Outcomes and throughput (mean ± sd over runs)

| arm | runs | submitted | accepted | rejected | succeeded | timed_out | other | done/s steady | done/s burst | done/s recovery |
|---|---|---|---|---|---|---|---|---|---|---|
| fifo | 5 | 182.60 ± 24.46 | 170.00 ± 16.54 | 12.60 ± 8.91 | 170.00 ± 16.54 | 0.00 ± 0.00 | 0.00 ± 0.00 | 0.37 ± 0.08 | 0.75 ± 0.15 | 0.92 ± 0.13 |
| fair | 5 | 182.60 ± 24.46 | 167.20 ± 16.30 | 15.40 ± 8.53 | 166.80 ± 15.99 | 0.40 ± 0.89 | 0.00 ± 0.00 | 0.37 ± 0.08 | 0.79 ± 0.12 | 0.87 ± 0.11 |

## Waiting time for a slot by tenant and class (successful jobs, all runs pooled)

| arm | tenant | class | n | wait p50, s | wait p95, s | wait max, s | p95 per run, s | first-step wait p95, s | n incl. expired | p95 incl. expired, s |
|---|---|---|---|---|---|---|---|---|---|---|
| fair | noisy | long | 134 | 10.99 | 38.12 | 42.22 | 28.67 ± 12.06 | 12.71 | 134 | 38.12 |
| fifo | noisy | long | 134 | 11.47 | 34.3 | 37.16 | 26.82 ± 10.55 | 9.4 | 134 | 34.3 |
| fair | noisy | short | 337 | 1.48 | 44.26 | 51.26 | 37.06 ± 11.76 | 11.77 | 337 | 44.26 |
| fifo | noisy | short | 349 | 2.19 | 41.91 | 49.0 | 35.72 ± 12.33 | 9.57 | 349 | 41.91 |
| fair | quiet-b | long | 91 | 9.06 | 40.59 | 42.64 | 24.71 ± 16.03 | 12.22 | 91 | 40.59 |
| fifo | quiet-b | long | 92 | 15.16 | 35.53 | 38.86 | 27.16 ± 11.08 | 13.22 | 92 | 35.53 |
| fair | quiet-b | short | 139 | 1.63 | 47.62 | 54.83 | 31.27 ± 20.54 | 14.97 | 141 | 52.96 |
| fifo | quiet-b | short | 142 | 3.07 | 45.68 | 49.38 | 34.70 ± 12.78 | 12.07 | 142 | 45.68 |
| fair | quiet-c | long | 44 | 3.76 | 10.94 | 14.43 | 7.83 ± 4.52 | 4.3 | 44 | 10.94 |
| fifo | quiet-c | long | 44 | 7.3 | 34.57 | 35.78 | 22.50 ± 13.32 | 12.07 | 44 | 34.57 |
| fair | quiet-c | short | 89 | 2.94 | 9.32 | 11.17 | 7.53 ± 2.45 | 3.31 | 89 | 9.32 |
| fifo | quiet-c | short | 89 | 8.53 | 43.31 | 49.83 | 34.08 ± 13.38 | 14.9 | 89 | 43.31 |

## Rejections and expired deadlines (sum over runs)

| arm | tenant | submitted | rejected | queue_full | tenant_queue_full | timed_out | succeeded |
|---|---|---|---|---|---|---|---|
| fair | noisy | 542 | 71 | 0 | 71 | 0 | 471 |
| fifo | noisy | 542 | 59 | 0 | 59 | 0 | 483 |
| fair | quiet-b | 238 | 6 | 0 | 6 | 2 | 230 |
| fifo | quiet-b | 238 | 4 | 0 | 4 | 0 | 234 |
| fair | quiet-c | 133 | 0 | 0 | 0 | 0 | 133 |
| fifo | quiet-c | 133 | 0 | 0 | 0 | 0 | 133 |

## Expired deadlines by tenant and class (sum over runs)

| arm | tenant | class | submitted | rejected | expired | expired % of accepted | succeeded |
|---|---|---|---|---|---|---|---|
| fair | noisy | long | 156 | 22 | 0 | 0.0 | 134 |
| fifo | noisy | long | 156 | 22 | 0 | 0.0 | 134 |
| fair | noisy | short | 386 | 49 | 0 | 0.0 | 337 |
| fifo | noisy | short | 386 | 37 | 0 | 0.0 | 349 |
| fair | quiet-b | long | 92 | 1 | 0 | 0.0 | 91 |
| fifo | quiet-b | long | 92 | 0 | 0 | 0.0 | 92 |
| fair | quiet-b | short | 146 | 5 | 2 | 1.4 | 139 |
| fifo | quiet-b | short | 146 | 4 | 0 | 0.0 | 142 |
| fair | quiet-c | long | 44 | 0 | 0 | 0.0 | 44 |
| fifo | quiet-c | long | 44 | 0 | 0 | 0.0 | 44 |
| fair | quiet-c | short | 89 | 0 | 0 | 0.0 | 89 |
| fifo | quiet-c | short | 89 | 0 | 0 | 0.0 | 89 |

## Share of processed work during the burst

| arm | tenant | demand share in burst | granted work share in burst | equal-weight share |
|---|---|---|---|---|
| fair | noisy | 56.3% | 51.4% | 33.3% |
| fifo | noisy | 56.3% | 56.2% | 33.3% |
| fair | quiet-b | 31.7% | 33.6% | 33.3% |
| fifo | quiet-b | 31.7% | 31.7% | 33.3% |
| fair | quiet-c | 12.1% | 15.0% | 33.3% |
| fifo | quiet-c | 12.1% | 12.0% | 33.3% |

## Queue and active steps by phase

| arm | phase | max queue | mean queue | max active | oldest queued age max, s |
|---|---|---|---|---|---|
| fair | steady | 0.20 ± 0.45 | 0.00 ± 0.01 | 12 | 0.0 |
| fifo | steady | 0.20 ± 0.45 | 0.00 ± 0.01 | 12 | 0.0 |
| fair | burst | 33.80 ± 7.76 | 16.41 ± 6.70 | 16 | 15.1 |
| fifo | burst | 39.20 ± 10.03 | 18.31 ± 7.18 | 16 | 14.0 |
| fair | recovery | 34.20 ± 9.20 | 9.14 ± 5.88 | 16 | 20.7 |
| fifo | recovery | 40.00 ± 11.16 | 11.66 ± 7.49 | 16 | 15.9 |

## Dispatcher restarts (continue-as-new) per run

| arm | seed | continue-as-new count |
|---|---|---|
| fifo | 101 | 2 |
| fair | 101 | 2 |
| fair | 102 | 1 |
| fifo | 102 | 1 |
| fifo | 103 | 2 |
| fair | 103 | 2 |
| fifo | 104 | 2 |
| fair | 104 | 2 |
| fair | 105 | 1 |
| fifo | 105 | 1 |
