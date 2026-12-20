# Part 3: work shares under saturation (closed loop)

```
started: 2026-12-20 15:16:50
window_s: 150.0
max_active: 16
quantum_s: 5.0
jobs_per_tenant: 36,18,12
tenants: ['noisy', 'quiet-b', 'quiet-c']
mix: {'short': 0.7, 'long': 0.3}
```

Every tenant always has jobs waiting, so the scheduler alone decides who runs. Expected share: proportional to the number of jobs in the system for FIFO, proportional to the weight for FAIR. Shares are measured over the window after the first quarter of the run.

| config | tenant | weight | jobs in system | expected share | granted work share | completed work share | completed jobs |
|---|---|---|---|---|---|---|---|
| fifo | noisy | 1.0 | 36 | 54.5% | 57.3% | 64.8% | 85 |
| fifo | quiet-b | 1.0 | 18 | 27.3% | 24.2% | 20.0% | 38 |
| fifo | quiet-c | 1.0 | 12 | 18.2% | 18.5% | 15.2% | 23 |
| fair-equal | noisy | 1.0 | 36 | 33.3% | 33.2% | 27.1% | 55 |
| fair-equal | quiet-b | 1.0 | 18 | 33.3% | 33.7% | 34.8% | 47 |
| fair-equal | quiet-c | 1.0 | 12 | 33.3% | 33.2% | 38.1% | 36 |
| fair-weighted | noisy | 1.0 | 36 | 14.3% | 16.5% | 0.0% | 0 |
| fair-weighted | quiet-b | 2.0 | 18 | 28.6% | 33.1% | 39.4% | 59 |
| fair-weighted | quiet-c | 4.0 | 12 | 57.1% | 50.4% | 60.6% | 60 |

## Largest deviation per configuration

| config | max |granted - expected|, points |
|---|---|
| fifo | 3.1 |
| fair-equal | 0.3 |
| fair-weighted | 6.7 |
