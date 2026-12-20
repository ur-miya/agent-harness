# Part 3: FIFO vs FAIR under overload (simulator)

```
started: 2026-12-20 16:13:57
seeds: [101, 102, 103]
arms: ['fifo', 'fair']
scale: 1.0
deadline_scale: 0.5
max_active: 16
max_queued: 60
max_queued_per_tenant: 20
tenant_cap: None
quantum_s: 5.0
overhead_s: 0.5
tenants: {'noisy': 0.6, 'quiet-b': 0.25, 'quiet-c': 0.15}
mix: {'short': 0.7, 'long': 0.3}
merged_with: None
temporalio: 1.38.0
python: 3.13.14
platform: Windows-11-10.0.26300-SP0
cpus: 8
```

Estimated capacity: 1.12 jobs/s at 16 slots (mean work 14.3 slot-seconds per job, including a measured overhead of 0.50 s per step). Phases: steady 60 s at 0.5x capacity, burst 40 s at 2x capacity, recovery 120 s at 0.5x capacity. Deadlines: short 30 s, long 150 s.

## Outcomes and throughput (mean ± sd over runs)

| arm | runs | submitted | accepted | rejected | succeeded | timed_out | other | done/s steady | done/s burst | done/s recovery |
|---|---|---|---|---|---|---|---|---|---|---|
| fifo | 3 | 182.00 ± 27.07 | 173.00 ± 19.05 | 9.00 ± 8.54 | 147.00 ± 4.58 | 26.00 ± 22.72 | 0.00 ± 0.00 | 0.39 ± 0.05 | 0.68 ± 0.16 | 0.73 ± 0.04 |
| fair | 3 | 182.00 ± 27.07 | 171.33 ± 19.50 | 10.67 ± 7.57 | 153.67 ± 4.16 | 17.67 ± 15.70 | 0.00 ± 0.00 | 0.39 ± 0.04 | 0.74 ± 0.09 | 0.76 ± 0.04 |

## Waiting time for a slot by tenant and class (successful jobs, all runs pooled)

| arm | tenant | class | n | wait p50, s | wait p95, s | wait max, s | p95 per run, s | first-step wait p95, s | n incl. expired | p95 incl. expired, s |
|---|---|---|---|---|---|---|---|---|---|---|
| fair | noisy | long | 78 | 12.53 | 43.28 | 45.16 | 29.58 ± 13.79 | 16.57 | 78 | 43.28 |
| fifo | noisy | long | 78 | 11.16 | 32.98 | 35.93 | 27.62 ± 10.62 | 10.63 | 78 | 32.98 |
| fair | noisy | short | 167 | 0.61 | 22.61 | 25.92 | 20.27 ± 3.22 | 8.26 | 200 | 27.44 |
| fifo | noisy | short | 169 | 0.67 | 22.53 | 25.78 | 21.29 ± 1.62 | 6.88 | 205 | 27.46 |
| fair | quiet-b | long | 56 | 12.36 | 36.83 | 37.63 | 25.52 ± 13.67 | 11.2 | 56 | 36.83 |
| fifo | quiet-b | long | 57 | 20.66 | 34.43 | 36.14 | 27.74 ± 11.52 | 12.92 | 57 | 34.43 |
| fair | quiet-b | short | 72 | 0.53 | 18.7 | 26.0 | 18.75 ± 5.67 | 7.66 | 92 | 28.59 |
| fifo | quiet-b | short | 69 | 0.54 | 22.9 | 26.06 | 22.12 ± 1.01 | 5.81 | 91 | 27.5 |
| fair | quiet-c | long | 32 | 2.41 | 10.91 | 14.26 | 9.09 ± 3.18 | 5.01 | 32 | 10.91 |
| fifo | quiet-c | long | 32 | 10.24 | 32.6 | 34.45 | 26.94 ± 10.07 | 12.33 | 32 | 32.6 |
| fair | quiet-c | short | 56 | 3.05 | 8.03 | 11.46 | 7.36 ± 1.04 | 3.42 | 56 | 8.03 |
| fifo | quiet-c | short | 36 | 0.49 | 23.07 | 25.51 | 17.67 ± 8.49 | 5.96 | 56 | 27.64 |

## Rejections and expired deadlines (sum over runs)

| arm | tenant | submitted | rejected | queue_full | tenant_queue_full | timed_out | succeeded |
|---|---|---|---|---|---|---|---|
| fair | noisy | 308 | 30 | 0 | 30 | 33 | 245 |
| fifo | noisy | 308 | 25 | 0 | 25 | 36 | 247 |
| fair | quiet-b | 150 | 2 | 0 | 2 | 20 | 128 |
| fifo | quiet-b | 150 | 2 | 0 | 2 | 22 | 126 |
| fair | quiet-c | 88 | 0 | 0 | 0 | 0 | 88 |
| fifo | quiet-c | 88 | 0 | 0 | 0 | 20 | 68 |

## Expired deadlines by tenant and class (sum over runs)

| arm | tenant | class | submitted | rejected | expired | expired % of accepted | succeeded |
|---|---|---|---|---|---|---|---|
| fair | noisy | long | 88 | 10 | 0 | 0.0 | 78 |
| fifo | noisy | long | 88 | 10 | 0 | 0.0 | 78 |
| fair | noisy | short | 220 | 20 | 33 | 16.5 | 167 |
| fifo | noisy | short | 220 | 15 | 36 | 17.6 | 169 |
| fair | quiet-b | long | 57 | 1 | 0 | 0.0 | 56 |
| fifo | quiet-b | long | 57 | 0 | 0 | 0.0 | 57 |
| fair | quiet-b | short | 93 | 1 | 20 | 21.7 | 72 |
| fifo | quiet-b | short | 93 | 2 | 22 | 24.2 | 69 |
| fair | quiet-c | long | 32 | 0 | 0 | 0.0 | 32 |
| fifo | quiet-c | long | 32 | 0 | 0 | 0.0 | 32 |
| fair | quiet-c | short | 56 | 0 | 0 | 0.0 | 56 |
| fifo | quiet-c | short | 56 | 0 | 20 | 35.7 | 36 |

## Share of processed work during the burst

| arm | tenant | demand share in burst | granted work share in burst | equal-weight share |
|---|---|---|---|---|
| fair | noisy | 50.0% | 44.9% | 33.3% |
| fifo | noisy | 50.0% | 50.0% | 33.3% |
| fair | quiet-b | 33.4% | 34.5% | 33.3% |
| fifo | quiet-b | 33.4% | 33.7% | 33.3% |
| fair | quiet-c | 16.6% | 20.6% | 33.3% |
| fifo | quiet-c | 16.6% | 16.3% | 33.3% |

## Queue and active steps by phase

| arm | phase | max queue | mean queue | max active | oldest queued age max, s |
|---|---|---|---|---|---|
| fair | steady | 0.00 ± 0.00 | 0.00 ± 0.00 | 9 | 0.0 |
| fifo | steady | 0.00 ± 0.00 | 0.00 ± 0.00 | 8 | 0.0 |
| fair | burst | 34.67 ± 8.50 | 16.78 ± 7.99 | 16 | 14.3 |
| fifo | burst | 42.00 ± 10.54 | 18.59 ± 9.29 | 16 | 13.5 |
| fair | recovery | 35.67 ± 9.02 | 8.00 ± 4.91 | 16 | 20.2 |
| fifo | recovery | 42.33 ± 10.60 | 10.58 ± 5.72 | 16 | 15.4 |

## Dispatcher restarts (continue-as-new) per run

| arm | seed | continue-as-new count |
|---|---|---|
| fifo | 101 | 2 |
| fair | 101 | 2 |
| fair | 102 | 1 |
| fifo | 102 | 1 |
| fifo | 103 | 2 |
| fair | 103 | 2 |
