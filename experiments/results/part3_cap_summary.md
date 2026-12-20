# Part 3: FIFO vs FAIR under overload (simulator)

```
started: 2026-12-20 15:46:36
seeds: [101, 102, 103]
arms: ['fifo+cap8', 'fair+cap8']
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
| fifo | 3 | 182.00 ± 27.07 | 171.00 ± 18.25 | 11.00 ± 10.00 | 171.00 ± 18.25 | 0.00 ± 0.00 | 0.00 ± 0.00 | 0.39 ± 0.05 | 0.68 ± 0.16 | 0.93 ± 0.16 |
| fair | 3 | 182.00 ± 27.07 | 167.67 ± 17.04 | 14.33 ± 10.26 | 167.00 ± 16.46 | 0.67 ± 1.15 | 0.00 ± 0.00 | 0.39 ± 0.05 | 0.72 ± 0.10 | 0.88 ± 0.13 |
| fifo+cap8 | 3 | 182.00 ± 27.07 | 168.67 ± 17.04 | 13.33 ± 10.26 | 168.67 ± 17.04 | 0.00 ± 0.00 | 0.00 ± 0.00 | 0.39 ± 0.04 | 0.62 ± 0.12 | 0.93 ± 0.16 |
| fair+cap8 | 3 | 182.00 ± 27.07 | 166.00 ± 17.35 | 16.00 ± 9.85 | 166.00 ± 17.35 | 0.00 ± 0.00 | 0.00 ± 0.00 | 0.39 ± 0.06 | 0.69 ± 0.08 | 0.88 ± 0.14 |

## Waiting time for a slot by tenant and class (successful jobs, all runs pooled)

| arm | tenant | class | n | wait p50, s | wait p95, s | wait max, s | p95 per run, s | first-step wait p95, s | n incl. expired | p95 incl. expired, s |
|---|---|---|---|---|---|---|---|---|---|---|
| fair | noisy | long | 75 | 8.98 | 37.02 | 42.22 | 29.29 ± 12.10 | 12.52 | 75 | 37.02 |
| fair+cap8 | noisy | long | 73 | 12.85 | 40.63 | 44.24 | 30.91 ± 13.30 | 11.49 | 73 | 40.63 |
| fifo | noisy | long | 75 | 11.2 | 35.44 | 37.16 | 28.62 ± 12.36 | 9.74 | 75 | 35.44 |
| fifo+cap8 | noisy | long | 75 | 15.11 | 40.01 | 42.38 | 29.42 ± 12.26 | 10.21 | 75 | 40.01 |
| fair | noisy | short | 196 | 2.09 | 44.53 | 50.53 | 38.87 ± 11.83 | 12.06 | 196 | 44.53 |
| fair+cap8 | noisy | short | 192 | 3.79 | 48.0 | 54.84 | 41.54 ± 13.92 | 11.38 | 192 | 48.0 |
| fifo | noisy | short | 204 | 3.21 | 42.32 | 49.0 | 37.21 ± 14.22 | 9.75 | 204 | 42.32 |
| fifo+cap8 | noisy | short | 197 | 6.46 | 41.53 | 51.51 | 38.53 ± 12.20 | 10.43 | 197 | 41.53 |
| fair | quiet-b | long | 56 | 15.68 | 41.63 | 42.64 | 27.88 ± 16.49 | 11.52 | 56 | 41.63 |
| fair+cap8 | quiet-b | long | 56 | 15.14 | 38.93 | 39.84 | 27.42 ± 16.66 | 10.82 | 56 | 38.93 |
| fifo | quiet-b | long | 57 | 24.05 | 36.87 | 38.86 | 29.35 ± 12.41 | 13.79 | 57 | 36.87 |
| fifo+cap8 | quiet-b | long | 57 | 16.86 | 35.6 | 38.78 | 27.91 ± 13.55 | 13.72 | 57 | 35.6 |
| fair | quiet-b | short | 86 | 2.31 | 53.06 | 54.83 | 35.54 ± 20.18 | 15.76 | 88 | 53.72 |
| fair+cap8 | quiet-b | short | 89 | 0.7 | 52.14 | 54.81 | 34.27 ± 20.45 | 15.19 | 89 | 52.14 |
| fifo | quiet-b | short | 89 | 4.03 | 48.48 | 49.38 | 37.62 ± 13.23 | 12.96 | 89 | 48.48 |
| fifo+cap8 | quiet-b | short | 89 | 0.9 | 49.28 | 51.33 | 37.22 ± 14.82 | 12.21 | 89 | 49.28 |
| fair | quiet-c | long | 32 | 5.13 | 10.9 | 14.43 | 9.03 ± 3.12 | 4.92 | 32 | 10.9 |
| fair+cap8 | quiet-c | long | 32 | 3.14 | 9.28 | 9.68 | 8.00 ± 2.35 | 4.43 | 32 | 9.28 |
| fifo | quiet-c | long | 32 | 8.63 | 35.05 | 35.78 | 26.27 ± 14.32 | 11.72 | 32 | 35.05 |
| fifo+cap8 | quiet-c | long | 32 | 7.31 | 32.75 | 37.22 | 25.31 ± 12.58 | 12.86 | 32 | 32.75 |
| fair | quiet-c | short | 56 | 3.62 | 9.95 | 11.17 | 8.76 ± 2.35 | 3.63 | 56 | 9.95 |
| fair+cap8 | quiet-c | short | 56 | 1.7 | 8.87 | 11.12 | 8.49 ± 1.62 | 4.37 | 56 | 8.87 |
| fifo | quiet-c | short | 56 | 13.71 | 46.74 | 49.83 | 36.50 ± 14.29 | 15.41 | 56 | 46.74 |
| fifo+cap8 | quiet-c | short | 56 | 7.79 | 47.48 | 50.81 | 33.69 ± 16.13 | 15.2 | 56 | 47.48 |

## Rejections and expired deadlines (sum over runs)

| arm | tenant | submitted | rejected | queue_full | tenant_queue_full | timed_out | succeeded |
|---|---|---|---|---|---|---|---|
| fair | noisy | 308 | 37 | 0 | 37 | 0 | 271 |
| fair+cap8 | noisy | 308 | 43 | 0 | 43 | 0 | 265 |
| fifo | noisy | 308 | 29 | 0 | 29 | 0 | 279 |
| fifo+cap8 | noisy | 308 | 36 | 0 | 36 | 0 | 272 |
| fair | quiet-b | 150 | 6 | 0 | 6 | 2 | 142 |
| fair+cap8 | quiet-b | 150 | 5 | 0 | 5 | 0 | 145 |
| fifo | quiet-b | 150 | 4 | 0 | 4 | 0 | 146 |
| fifo+cap8 | quiet-b | 150 | 4 | 0 | 4 | 0 | 146 |
| fair | quiet-c | 88 | 0 | 0 | 0 | 0 | 88 |
| fair+cap8 | quiet-c | 88 | 0 | 0 | 0 | 0 | 88 |
| fifo | quiet-c | 88 | 0 | 0 | 0 | 0 | 88 |
| fifo+cap8 | quiet-c | 88 | 0 | 0 | 0 | 0 | 88 |

## Expired deadlines by tenant and class (sum over runs)

| arm | tenant | class | submitted | rejected | expired | expired % of accepted | succeeded |
|---|---|---|---|---|---|---|---|
| fair | noisy | long | 88 | 13 | 0 | 0.0 | 75 |
| fair+cap8 | noisy | long | 88 | 15 | 0 | 0.0 | 73 |
| fifo | noisy | long | 88 | 13 | 0 | 0.0 | 75 |
| fifo+cap8 | noisy | long | 88 | 13 | 0 | 0.0 | 75 |
| fair | noisy | short | 220 | 24 | 0 | 0.0 | 196 |
| fair+cap8 | noisy | short | 220 | 28 | 0 | 0.0 | 192 |
| fifo | noisy | short | 220 | 16 | 0 | 0.0 | 204 |
| fifo+cap8 | noisy | short | 220 | 23 | 0 | 0.0 | 197 |
| fair | quiet-b | long | 57 | 1 | 0 | 0.0 | 56 |
| fair+cap8 | quiet-b | long | 57 | 1 | 0 | 0.0 | 56 |
| fifo | quiet-b | long | 57 | 0 | 0 | 0.0 | 57 |
| fifo+cap8 | quiet-b | long | 57 | 0 | 0 | 0.0 | 57 |
| fair | quiet-b | short | 93 | 5 | 2 | 2.3 | 86 |
| fair+cap8 | quiet-b | short | 93 | 4 | 0 | 0.0 | 89 |
| fifo | quiet-b | short | 93 | 4 | 0 | 0.0 | 89 |
| fifo+cap8 | quiet-b | short | 93 | 4 | 0 | 0.0 | 89 |
| fair | quiet-c | long | 32 | 0 | 0 | 0.0 | 32 |
| fair+cap8 | quiet-c | long | 32 | 0 | 0 | 0.0 | 32 |
| fifo | quiet-c | long | 32 | 0 | 0 | 0.0 | 32 |
| fifo+cap8 | quiet-c | long | 32 | 0 | 0 | 0.0 | 32 |
| fair | quiet-c | short | 56 | 0 | 0 | 0.0 | 56 |
| fair+cap8 | quiet-c | short | 56 | 0 | 0 | 0.0 | 56 |
| fifo | quiet-c | short | 56 | 0 | 0 | 0.0 | 56 |
| fifo+cap8 | quiet-c | short | 56 | 0 | 0 | 0.0 | 56 |

## Share of processed work during the burst

| arm | tenant | demand share in burst | granted work share in burst | equal-weight share |
|---|---|---|---|---|
| fair | noisy | 50.0% | 45.6% | 33.3% |
| fair+cap8 | noisy | 50.0% | 43.9% | 33.3% |
| fifo | noisy | 50.0% | 50.7% | 33.3% |
| fifo+cap8 | noisy | 50.0% | 47.7% | 33.3% |
| fair | quiet-b | 33.4% | 34.3% | 33.3% |
| fair+cap8 | quiet-b | 33.4% | 35.9% | 33.3% |
| fifo | quiet-b | 33.4% | 33.0% | 33.3% |
| fifo+cap8 | quiet-b | 33.4% | 35.4% | 33.3% |
| fair | quiet-c | 16.6% | 20.1% | 33.3% |
| fair+cap8 | quiet-c | 16.6% | 20.2% | 33.3% |
| fifo | quiet-c | 16.6% | 16.3% | 33.3% |
| fifo+cap8 | quiet-c | 16.6% | 16.9% | 33.3% |

## Queue and active steps by phase

| arm | phase | max queue | mean queue | max active | oldest queued age max, s |
|---|---|---|---|---|---|
| fair | steady | 0.33 ± 0.58 | 0.01 ± 0.01 | 8 | 0.0 |
| fair+cap8 | steady | 0.00 ± 0.00 | 0.00 ± 0.00 | 9 | 0.0 |
| fifo | steady | 0.33 ± 0.58 | 0.01 ± 0.01 | 8 | 0.0 |
| fifo+cap8 | steady | 0.00 ± 0.00 | 0.00 ± 0.00 | 9 | 0.0 |
| fair | burst | 35.67 ± 7.64 | 17.28 ± 8.29 | 16 | 15.1 |
| fair+cap8 | burst | 36.67 ± 10.26 | 18.20 ± 7.86 | 16 | 15.1 |
| fifo | burst | 41.00 ± 11.53 | 18.79 ± 9.02 | 16 | 14.0 |
| fifo+cap8 | burst | 41.67 ± 12.50 | 19.00 ± 7.82 | 16 | 13.6 |
| fair | recovery | 37.33 ± 9.50 | 9.81 ± 6.17 | 16 | 20.7 |
| fair+cap8 | recovery | 37.00 ± 10.54 | 10.20 ± 6.59 | 16 | 19.9 |
| fifo | recovery | 42.67 ± 11.06 | 13.54 ± 8.71 | 16 | 15.9 |
| fifo+cap8 | recovery | 42.00 ± 10.54 | 12.84 ± 8.17 | 16 | 15.7 |

## Dispatcher restarts (continue-as-new) per run

| arm | seed | continue-as-new count |
|---|---|---|
| fifo | 101 | 2 |
| fair | 101 | 2 |
| fair | 102 | 1 |
| fifo | 102 | 1 |
| fifo | 103 | 2 |
| fair | 103 | 2 |
| fifo+cap8 | 101 | 2 |
| fair+cap8 | 101 | 2 |
| fair+cap8 | 102 | 1 |
| fifo+cap8 | 102 | 1 |
| fifo+cap8 | 103 | 2 |
| fair+cap8 | 103 | 2 |
