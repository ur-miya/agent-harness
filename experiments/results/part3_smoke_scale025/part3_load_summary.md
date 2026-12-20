# Part 3: FIFO vs FAIR under overload (simulator)

```
started: 2026-12-20 13:26:46
seeds: [101]
arms: ['fifo', 'fair']
scale: 0.25
max_active: 16
max_queued: 60
max_queued_per_tenant: 20
tenant_cap: None
quantum_s: 5.0
tenants: {'noisy': 0.6, 'quiet-b': 0.25, 'quiet-c': 0.15}
mix: {'short': 0.7, 'long': 0.3}
temporalio: 1.38.0
python: 3.13.14
platform: Windows-11-10.0.26300-SP0
cpus: 8
```

Estimated capacity: 5.08 jobs/s at 16 slots (mean work 3.2 slot-seconds per job). Phases: steady 15 s at 0.5x capacity, burst 10 s at 2x capacity, recovery 30 s at 0.5x capacity.

## Outcomes and throughput (mean ± sd over runs)

| arm | runs | submitted | accepted | rejected | succeeded | timed_out | other | done/s steady | done/s burst | done/s recovery |
|---|---|---|---|---|---|---|---|---|---|---|
| fifo | 1 | 216.00 ± 0.00 | 176.00 ± 0.00 | 40.00 ± 0.00 | 130.00 ± 0.00 | 46.00 ± 0.00 | 0.00 ± 0.00 | 1.73 ± 0.00 | 1.60 ± 0.00 | 1.57 ± 0.00 |
| fair | 1 | 216.00 ± 0.00 | 170.00 ± 0.00 | 46.00 ± 0.00 | 134.00 ± 0.00 | 36.00 ± 0.00 | 0.00 ± 0.00 | 1.73 ± 0.00 | 1.70 ± 0.00 | 1.93 ± 0.00 |

## Waiting time for a slot by tenant and class (successful jobs, all runs pooled)

| arm | tenant | class | n | wait p50, s | wait p95, s | wait max, s | p95 per run, s | first-step wait p95, s | n incl. expired | p95 incl. expired, s |
|---|---|---|---|---|---|---|---|---|---|---|
| fair | noisy | long | 23 | 13.91 | 18.65 | 20.5 | 18.65 ± 0.00 | 6.04 | 23 | 18.65 |
| fifo | noisy | long | 21 | 12.31 | 15.65 | 16.0 | 15.65 ± 0.00 | 4.3 | 21 | 15.65 |
| fair | noisy | short | 37 | 1.23 | 13.1 | 13.61 | 13.10 ± 0.00 | 4.16 | 60 | 14.05 |
| fifo | noisy | short | 50 | 4.37 | 12.18 | 13.46 | 12.18 ± 0.00 | 4.48 | 67 | 13.64 |
| fair | quiet-b | long | 22 | 11.85 | 17.15 | 18.6 | 17.15 ± 0.00 | 4.45 | 22 | 17.15 |
| fifo | quiet-b | long | 23 | 12.19 | 15.71 | 16.26 | 15.71 ± 0.00 | 4.26 | 23 | 15.71 |
| fair | quiet-b | short | 19 | 4.92 | 11.71 | 11.95 | 11.71 ± 0.00 | 3.28 | 32 | 14.0 |
| fifo | quiet-b | short | 16 | 5.09 | 10.88 | 12.2 | 10.88 ± 0.00 | 3.31 | 32 | 13.69 |
| fair | quiet-c | long | 12 | 4.5 | 6.22 | 6.38 | 6.22 ± 0.00 | 1.64 | 12 | 6.22 |
| fifo | quiet-c | long | 12 | 11.84 | 15.46 | 16.12 | 15.46 ± 0.00 | 4.68 | 12 | 15.46 |
| fair | quiet-c | short | 21 | 5.36 | 6.64 | 7.29 | 6.64 ± 0.00 | 3.09 | 21 | 6.64 |
| fifo | quiet-c | short | 8 | 0.97 | 10.99 | 11.6 | 10.99 ± 0.00 | 2.62 | 21 | 13.76 |

## Rejections and expired deadlines (sum over runs)

| arm | tenant | submitted | rejected | queue_full | tenant_queue_full | timed_out | succeeded |
|---|---|---|---|---|---|---|---|
| fair | noisy | 123 | 40 | 0 | 40 | 23 | 60 |
| fifo | noisy | 123 | 35 | 0 | 35 | 17 | 71 |
| fair | quiet-b | 60 | 6 | 0 | 6 | 13 | 41 |
| fifo | quiet-b | 60 | 5 | 0 | 5 | 16 | 39 |
| fair | quiet-c | 33 | 0 | 0 | 0 | 0 | 33 |
| fifo | quiet-c | 33 | 0 | 0 | 0 | 13 | 20 |

## Share of processed work during the burst

| arm | tenant | demand share in burst | granted work share in burst | equal-weight share |
|---|---|---|---|---|
| fair | noisy | 51.8% | 39.0% | 33.3% |
| fifo | noisy | 51.8% | 38.2% | 33.3% |
| fair | quiet-b | 33.2% | 44.5% | 33.3% |
| fifo | quiet-b | 33.2% | 56.5% | 33.3% |
| fair | quiet-c | 15.0% | 16.5% | 33.3% |
| fifo | quiet-c | 15.0% | 5.3% | 33.3% |

## Queue and active steps by phase

| arm | phase | max queue | mean queue | max active | oldest queued age max, s |
|---|---|---|---|---|---|
| fair | steady | 2.00 ± 0.00 | 0.20 ± 0.00 | 12 | 0.1 |
| fifo | steady | 18.00 ± 0.00 | 1.54 ± 0.00 | 13 | 1.4 |
| fair | burst | 51.00 ± 0.00 | 22.90 ± 0.00 | 16 | 4.9 |
| fifo | burst | 55.00 ± 0.00 | 35.83 ± 0.00 | 16 | 2.8 |
| fair | recovery | 50.00 ± 0.00 | 32.85 ± 0.00 | 16 | 6.8 |
| fifo | recovery | 55.00 ± 0.00 | 39.15 ± 0.00 | 16 | 4.5 |
